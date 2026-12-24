import csv
import base64
import hashlib
import hmac
import json
import os
import re
import struct
import threading
import time
from datetime import datetime, timedelta, timezone
import requests

_HTTP = requests.Session()
_SYMBOL_RE = re.compile(r"^[A-Za-z0-9_\-& ]{3,45}$")
MAX_ORDER_QTY = int(os.environ.get("MAX_ORDER_QTY", "2000"))
_login_cache = {}
_cache_lock = threading.Lock()
_CACHE_TTL = 3 * 3600  # Kotak session din bhar chalta hai; order par session kharab mile to apne aap naya login
_login_fail = {}   # ck -> (kab tak ruko, sandesh)
_login_single = threading.Lock()

IST = timezone(timedelta(hours=5, minutes=30))
INDEX_SEGMENT = {"NIFTY": "nse_fo", "BANKNIFTY": "nse_fo", "FINNIFTY": "nse_fo", "SENSEX": "bse_fo"}
ORDER_SOURCE = "NEOTRADEAPI"

_scrip = {}
_scrip_lock = threading.Lock()
_ltp_cache = {}
_OPT_RE = re.compile(r"^(NIFTY|BANKNIFTY|FINNIFTY|SENSEX)\s+(\d{3,6})\s+(CE|PE)$")


TICK = 0.05
ORDER_TYPES = ("MKT", "L", "SL", "SL-M")


def tick_round(px, up=False):
    """Option bhav 0.05 ke tick me (Kotak/NSE isi me order lete hain)."""
    import math
    try:
        n = float(px) / TICK
    except (TypeError, ValueError):
        return 0.0
    n = math.ceil(n - 1e-9) if up else math.floor(n + 1e-9)
    return round(max(TICK, n * TICK), 2)


def _norm_status(raw):
    """Kotak ke ordSt ko saaf naam me: COMPLETE / REJECTED / CANCELLED / TRIGGER_PENDING / OPEN / UNKNOWN."""
    st = str(raw or "").strip().lower()
    if not st:
        return "UNKNOWN"
    if "reject" in st:
        return "REJECTED"
    if "cancel" in st:
        return "CANCELLED"
    if "trigger" in st:
        return "TRIGGER_PENDING"
    if "complete" in st or "traded" in st or "filled" in st or st == "fill":
        return "COMPLETE"
    if "open" in st or "pending" in st or "put order" in st or "validation" in st or "modif" in st:
        return "OPEN"
    return "UNKNOWN"


def _today_ist():
    return datetime.now(IST).date()


def parse_app_symbol(symbol):
    m = _OPT_RE.match(str(symbol or "").strip().upper())
    if not m:
        return None
    return m.group(1), int(m.group(2)), m.group(3)


def generate_totp(secret: str) -> str:
    try:
        clean = str(secret or "").strip().replace(" ", "").upper()
        if not clean:
            return ""
        padding = "=" * ((8 - (len(clean) % 8)) % 8)
        key = base64.b32decode(clean + padding, casefold=True)
        counter = int(time.time() // 30)
        digest = hmac.new(key, struct.pack(">Q", counter), hashlib.sha1).digest()
        offset = digest[-1] & 0x0F
        code = (struct.unpack(">I", digest[offset:offset + 4])[0] & 0x7FFFFFFF) % 1000000
        return f"{code:06d}"
    except Exception:
        return ""


class UniversalBrokerEngine:
    @staticmethod
    def _kotak_live_login(cid: str, consumer_key: str, mpin: str, totp_secret: str) -> dict:
        totp_code = generate_totp(totp_secret)
        if not totp_code:
            return {"ok": False, "msg": "Invalid TOTP Secret Key."}
        if "," not in cid:
            return {"ok": False, "msg": "Mobile Number ke baad comma lagakar UCC daalein (e.g. 8696829601, AB123)"}
        raw_mob, ucc = [p.strip() for p in cid.split(",", 1)]
        ucc = ucc.upper()
        mob = raw_mob if raw_mob.startswith("+91") else (
            f"+91{raw_mob}" if raw_mob.isdigit() and len(raw_mob) == 10 else raw_mob
        )
        headers = {
            "Authorization": consumer_key,
            "neo-fin-key": "neotradeapi",
            "Content-Type": "application/json",
        }
        try:
            r1 = _HTTP.post(
                "https://mis.kotaksecurities.com/login/1.0/tradeApiLogin",
                headers=headers,
                json={"mobileNumber": mob, "ucc": ucc, "totp": totp_code},
                timeout=10,
            )
            d1 = r1.json() if r1.text else {}
            data1 = d1.get("data") or {}
            view_token, view_sid = data1.get("token"), data1.get("sid")
            if not (view_token and view_sid):
                err = d1.get("error") or d1.get("message") or f"HTTP {r1.status_code}"
                return {"ok": False, "msg": f"Kotak TOTP Login Failed: {err}"}

            h2 = dict(headers)
            h2["Auth"], h2["sid"] = view_token, view_sid
            r2 = _HTTP.post(
                "https://mis.kotaksecurities.com/login/1.0/tradeApiValidate",
                headers=h2,
                json={"mpin": mpin},
                timeout=10,
            )
            d2 = r2.json() if r2.text else {}
            data2 = d2.get("data") or {}
            trade_token, trade_sid = data2.get("token"), data2.get("sid")
            base_url = data2.get("baseUrl") or "https://gw-napi.kotaksecurities.com"
            if not (trade_token and trade_sid):
                err = d2.get("error") or d2.get("message") or f"HTTP {r2.status_code}"
                return {"ok": False, "msg": f"Kotak MPIN Validate Failed: {err}"}
            return {
                "ok": True,
                "msg": f"Kotak Neo LIVE Connected ({ucc})!",
                "session_token": trade_token,
                "sid": trade_sid,
                "base_url": base_url,
                "feed_url": str(data2.get("feedUrl") or ""),
                "ucc": ucc,
            }
        except Exception as e:
            return {"ok": False, "msg": f"Kotak Server Error: {str(e)[:80]}"}

    @staticmethod
    def _kotak_login_cached(cid, consumer_key, mpin, totp_secret, force=False) -> dict:
        """Ek samay me sirf EK login (baaki threads intezaar karke wahi session lete hain).
        Fail hone par kuch der dobara login nahi — Kotak '429 too many request' se bachav."""
        ck = hashlib.sha256(f"{cid}|{consumer_key}".encode()).hexdigest()
        with _cache_lock:
            hit = _login_cache.get(ck)
            if hit and not force and time.time() - hit[0] < _CACHE_TTL:
                return hit[1]
            fail = _login_fail.get(ck)
            if fail and time.time() < fail[0]:
                wait = int(fail[0] - time.time())
                return {"ok": False, "msg": f"{fail[1]} — {wait}s baad dobara try hoga (Kotak limit se bachav)."}
        with _login_single:
            with _cache_lock:  # doosre thread ne abhi-abhi login kar liya ho to wahi lo
                hit = _login_cache.get(ck)
                if hit and time.time() - hit[0] < (_CACHE_TTL if not force else 20):
                    return hit[1]
                fail = _login_fail.get(ck)
                if fail and time.time() < fail[0]:
                    return {"ok": False, "msg": f"{fail[1]} — {int(fail[0] - time.time())}s baad dobara try hoga (Kotak limit se bachav)."}
            res = UniversalBrokerEngine._kotak_live_login(cid, consumer_key, mpin, totp_secret)
            with _cache_lock:
                if res.get("ok"):
                    _login_cache[ck] = (time.time(), res)
                    _login_fail.pop(ck, None)
                else:
                    msg = str(res.get("msg", "Login fail"))
                    many = "429" in msg or "too many" in msg.lower()
                    _login_fail[ck] = (time.time() + (300 if many else 90), msg[:120])
            return res

    @staticmethod
    def _login_for(broker: dict) -> dict:
        cid = str(broker.get("client_id", "")).strip()
        api_key = str(broker.get("api_key", "")).strip()
        mpin = str(broker.get("mpin", "")).strip()
        totp = str(broker.get("totp_secret", "")).strip()
        if str(broker.get("broker_type", "")).upper() != "KOTAK_NEO" or not (cid and api_key and mpin and totp):
            return {"ok": False, "msg": "Sirf Kotak Neo (TOTP ke saath) supported hai."}
        return UniversalBrokerEngine._kotak_login_cached(cid, api_key, mpin, totp)

    @staticmethod
    def warm_scrip_master(broker: dict, force: bool = False) -> dict:
        login = UniversalBrokerEngine._login_for(broker)
        if not login.get("ok"):
            return {"ok": False, "msg": login.get("msg")}
        api_key = str(broker.get("api_key", "")).strip()
        today = _today_ist().isoformat()
        need = sorted(set(INDEX_SEGMENT.values()))
        with _scrip_lock:
            if not force and all(_scrip.get(sg, {}).get("day") == today for sg in need):
                return {"ok": True, "msg": "Scrip master already loaded."}
        try:
            r = _HTTP.get(
                f"{login['base_url'].rstrip('/')}/script-details/1.0/masterscrip/file-paths",
                headers={"Authorization": api_key},
                timeout=15,
            )
            if r.status_code != 200:
                return {"ok": False, "msg": f"Scrip master list HTTP {r.status_code}"}
            paths = (r.json().get("data") or {}).get("filesPaths") or []
        except Exception as e:
            return {"ok": False, "msg": f"Scrip master error: {str(e)[:60]}"}

        names_by_seg = {}
        for name, sg in INDEX_SEGMENT.items():
            names_by_seg.setdefault(sg, set()).add(name)
        loaded = []
        for sg in need:
            url = next((u for u in paths if sg in str(u).lower()), None)
            if not url:
                continue
            try:
                resp = _HTTP.get(url, timeout=90, stream=True)
                resp.raise_for_status()
                resp.encoding = "utf-8"  # bina charset wali CSV me lines bytes aati hain — tab parse fail hota
                lines = resp.iter_lines(decode_unicode=True)
                header_line = next(lines, None)
                if not header_line:
                    continue
                header = [h.strip() for h in next(csv.reader([header_line]))]
                keys = tuple(n for n in names_by_seg[sg])
                rows = {}
                for line in lines:
                    if not line or not any(k in line for k in keys):
                        continue
                    vals = next(csv.reader([line]))
                    row = {header[i]: (vals[i] or "").strip() for i in range(min(len(header), len(vals)))}
                    name = row.get("pSymbolName", "").upper()
                    opt = row.get("pOptionType", "").upper()
                    if name not in names_by_seg[sg] or opt not in ("CE", "PE"):
                        continue
                    try:
                        raw_strike = row.get("dStrikePrice;") or row.get("dStrikePrice") or 0
                        strike = int(round(float(raw_strike) / 100.0))
                        exp_raw = int(float(row.get("pExpiryDate") or 0))
                        exp = datetime.fromtimestamp(exp_raw, IST).date()
                        if exp.year < 2020:  # NSE files me samay 1-Jan-1980 se ginte hain (1970 se nahi) — 10 saal jodo
                            exp = datetime.fromtimestamp(exp_raw + 315532800, IST).date()
                        lot = int(float(row.get("lLotSize") or 0))
                    except (ValueError, OverflowError, OSError):
                        continue
                    ts, token = row.get("pTrdSymbol", ""), row.get("pSymbol", "")
                    if strike <= 0 or lot <= 0 or not ts or not token:
                        continue
                    rows.setdefault((name, strike, opt), []).append((exp, ts, token, lot))
                for v in rows.values():
                    v.sort(key=lambda x: x[0])
                if rows:
                    with _scrip_lock:
                        _scrip[sg] = {"day": today, "rows": rows}
                    loaded.append(f"{sg}: {len(rows)}")
            except Exception as e:
                return {"ok": False, "msg": f"Scrip CSV ({sg}) error: {str(e)[:60]}"}
        if not loaded:
            return {"ok": False, "msg": "Scrip master me index options nahi mile."}
        return {"ok": True, "msg": "Scrip master loaded (" + ", ".join(loaded) + ")"}

    @staticmethod
    def get_option_info(symbol: str):
        parsed = parse_app_symbol(symbol)
        if not parsed:
            return None
        name, strike, opt = parsed
        sg = INDEX_SEGMENT[name]
        today = _today_ist()
        with _scrip_lock:
            book = _scrip.get(sg)
            if not book or book.get("day") != today.isoformat():
                return None
            cands = book["rows"].get((name, strike, opt), [])
            for exp, ts, token, lot in cands:
                if exp >= today:
                    return {"seg": sg, "ts": ts, "token": token, "lot": lot, "expiry": exp.isoformat()}
        return None

    @staticmethod
    def get_ltp(broker: dict, symbol: str):
        info = UniversalBrokerEngine.get_option_info(symbol)
        if not info:
            return None
        try:
            KotakFeed.want(info["seg"], info["token"])
            ws = KotakFeed.ltp(info["token"])
        except Exception:
            ws = None  # feed na chale to REST se bhav
        if ws:
            return ws
        hit = _ltp_cache.get(info["token"])
        if hit and time.time() - hit[0] < 1.0:
            return hit[1]
        login = UniversalBrokerEngine._login_for(broker)
        if not login.get("ok"):
            return None
        neo = f"{info['seg']}|{info['token']}"
        try:
            r = _HTTP.get(
                f"{login['base_url'].rstrip('/')}/script-details/1.0/quotes/neosymbol/{neo}/ltp",
                headers={
                    "Authorization": str(broker.get("api_key", "")).strip(),
                    "Content-Type": "application/x-www-form-urlencoded",
                },
                timeout=3,
            )
            if r.status_code != 200:
                return None
            body = r.json()
            items = body if isinstance(body, list) else (body.get("data") if isinstance(body, dict) else None)
            for q in items or []:
                if isinstance(q, dict) and str(q.get("exchange_token")) == str(info["token"]) and q.get("ltp") is not None:
                    ltp = float(q["ltp"])
                    if ltp > 0:
                        _ltp_cache[info["token"]] = (time.time(), ltp)
                        return ltp
        except Exception:
            return None
        return None

    @staticmethod
    def get_depth(broker: dict, symbol: str):
        """Bid/Ask (market depth) — spread bada ho to entry rokne ke liye. Na mile to None (rok nahi lagti)."""
        info = UniversalBrokerEngine.get_option_info(symbol)
        if not info:
            return None
        login = UniversalBrokerEngine._login_for(broker)
        if not login.get("ok"):
            return None
        try:
            r = _HTTP.get(
                f"{login['base_url'].rstrip('/')}/script-details/1.0/quotes/neosymbol/{info['seg']}|{info['token']}/depth",
                headers={"Authorization": str(broker.get("api_key", "")).strip(),
                         "Content-Type": "application/x-www-form-urlencoded"},
                timeout=4,
            )
            if r.status_code != 200:
                return None
            body = r.json()

            def find(o, key, d=0):
                if d > 5:
                    return None
                if isinstance(o, dict):
                    if key in o:
                        return o[key]
                    for v in o.values():
                        x = find(v, key, d + 1)
                        if x is not None:
                            return x
                elif isinstance(o, list):
                    for v in o[:5]:
                        x = find(v, key, d + 1)
                        if x is not None:
                            return x
                return None

            dep = find(body, "depth") or {}
            buy, sell = dep.get("buy") or [], dep.get("sell") or []
            bid = float((buy[0] or {}).get("price") or 0) if buy else 0.0
            ask = float((sell[0] or {}).get("price") or 0) if sell else 0.0
            if bid <= 0 or ask <= 0 or ask < bid:
                return None
            mid = (bid + ask) / 2
            return {"bid": bid, "ask": ask, "spread_pct": round((ask - bid) / mid * 100, 2)}
        except Exception:
            return None

    @staticmethod
    def get_funds(broker: dict) -> dict:
        """Kotak 'limits' (margin/fund). Field naam pakke nahi — jo number mile wahi, warna None."""
        login = UniversalBrokerEngine._login_for(broker)
        if not login.get("ok"):
            return {"ok": False, "msg": login.get("msg", "Kotak login nahi hua")}
        try:
            r = _HTTP.post(
                f"{login['base_url'].rstrip('/')}/quick/user/limits",
                headers={"Sid": login["sid"], "Auth": login["session_token"],
                         "Content-Type": "application/x-www-form-urlencoded"},
                data={"jData": json.dumps({"seg": "ALL", "exch": "ALL", "prod": "ALL"})},
                timeout=6,
            )
            body = r.json() if r.text.strip().startswith(("{", "[")) else {}
        except Exception as e:
            return {"ok": False, "msg": f"Limits error: {type(e).__name__}"}
        if not isinstance(body, dict):
            return {"ok": False, "msg": "Limits ka jawab samajh nahi aaya"}
        flat = {}
        for k, v in body.items():
            if isinstance(v, dict):
                for k2, v2 in v.items():
                    flat[k2] = v2
            else:
                flat[k] = v
        def num(*keys):
            for key in keys:
                try:
                    if key in flat and flat[key] not in (None, "") and float(flat[key]) == float(flat[key]):
                        return round(float(flat[key]), 2)
                except (TypeError, ValueError):
                    continue
            return None
        # Kotak ka apna "Net" (available) sabse pehle; na ho to Cash + Collateral - MarginUsed se hisaab
        net = num("Net", "net", "NetAvailable", "AvailableMargin", "availableMargin")
        cash = num("Cash", "CashAvailable", "NotionalCash", "cash", "PayIn")
        coll = num("CollateralValue", "Collateral", "collateral")
        used = num("MarginUsed", "marginUsed", "UtilisedMargin", "MarginUsedPrsnt")
        calc = None
        if cash is not None or coll is not None:
            calc = round((cash or 0.0) + (coll or 0.0) - (used or 0.0), 2)
        if net is None:
            net = calc
        parts = " | ".join(f"{k} {v}" for k, v in (("Net", num("Net", "net")), ("Cash", cash), ("Collateral", coll),
                                                     ("MarginUsed", used), ("Cash+Coll-Used", calc)) if v is not None)
        return {"ok": net is not None, "net": net, "calc": calc, "parts": parts, "keys": sorted(flat)[:25],
                "msg": (f"Fund: Rs.{net}" + (f" ({parts})" if parts else "")) if net is not None
                else f"Fund ka number pehchana nahi gaya (fields: {', '.join(sorted(flat)[:8])})"}

    @staticmethod
    def get_index_ltp(broker: dict) -> dict:
        """Index ka live bhav Kotak se (har 2 sec) — chart + khule trade ke niyam (app.py _idx_now) isi se chalte hain."""
        names = {"NIFTY": "nse_cm|Nifty 50", "BANKNIFTY": "nse_cm|Nifty Bank",
                 "FINNIFTY": "nse_cm|Nifty Fin Service", "SENSEX": "bse_cm|SENSEX"}
        login = UniversalBrokerEngine._login_for(broker)
        if not login.get("ok"):
            return {}
        out = {}
        hdr = {"Authorization": str(broker.get("api_key", "")).strip(),
               "Content-Type": "application/x-www-form-urlencoded"}
        for key, neo in names.items():
            try:
                r = _HTTP.get(f"{login['base_url'].rstrip('/')}/script-details/1.0/quotes/neosymbol/{neo}/ltp",
                              headers=hdr, timeout=3)
                if r.status_code != 200:
                    continue
                body = r.json()
                items = body if isinstance(body, list) else (body.get("data") if isinstance(body, dict) else None)
                for q in items or []:
                    if isinstance(q, dict) and q.get("ltp") not in (None, ""):
                        v = float(q["ltp"])
                        if v > 0:
                            out[key] = v
                            break
            except Exception:
                continue
        return out

    @staticmethod
    def get_ltp_many(broker: dict, symbols) -> dict:
        """Option chain ke liye kai contracts ka LTP ek Kotak call me (na chale to ek-ek karke, max 30)."""
        infos = {}
        for sym in list(symbols)[:30]:
            info = UniversalBrokerEngine.get_option_info(sym)
            if info:
                infos[sym] = info
        if not infos:
            return {}
        out, now = {}, time.time()
        need = {}
        for sym, info in infos.items():
            try:
                KotakFeed.want(info["seg"], info["token"], cap=150)   # ⚡ websocket par subscribe — agli baar har tick ka bhav turant
                ws = KotakFeed.ltp(info["token"], 3.0)
            except Exception:
                ws = None
            if ws:
                out[sym] = ws
                continue
            hit = _ltp_cache.get(info["token"])
            if hit and now - hit[0] < 2.0:
                out[sym] = hit[1]
            else:
                need[sym] = info
        if not need:
            return out
        login = UniversalBrokerEngine._login_for(broker)
        if not login.get("ok"):
            return out
        by_token = {str(i["token"]): sym for sym, i in need.items()}
        neo = ",".join(f"{i['seg']}|{i['token']}" for i in need.values())
        try:
            r = _HTTP.get(
                f"{login['base_url'].rstrip('/')}/script-details/1.0/quotes/neosymbol/{neo}/ltp",
                headers={"Authorization": str(broker.get("api_key", "")).strip(),
                         "Content-Type": "application/x-www-form-urlencoded"},
                timeout=5,
            )
            if r.status_code == 200:
                body = r.json()
                items = body if isinstance(body, list) else (body.get("data") if isinstance(body, dict) else None)
                for q in items or []:
                    if not isinstance(q, dict):
                        continue
                    sym = by_token.get(str(q.get("exchange_token")))
                    try:
                        ltp = float(q.get("ltp"))
                    except (TypeError, ValueError):
                        continue
                    if sym and ltp > 0:
                        out[sym] = ltp
                        _ltp_cache[need[sym]["token"]] = (now, ltp)
        except Exception:
            pass
        if not any(sym in out for sym in need):
            for sym in list(need)[:12]:  # batch na chala to ek-ek karke (thode hi)
                v = UniversalBrokerEngine.get_ltp(broker, sym)
                if v:
                    out[sym] = v
        return out

    @staticmethod
    def test_connection(broker: dict) -> dict:
        btype = str(broker.get("broker_type", "")).upper()
        cid = str(broker.get("client_id", "")).strip()
        api_key = str(broker.get("api_key", "")).strip()
        mpin = str(broker.get("mpin", "")).strip()
        access_token = str(broker.get("access_token", "")).strip() or api_key
        totp = str(broker.get("totp_secret", "")).strip()
        if not cid:
            return {"ok": False, "msg": "Mobile Number ya Client ID missing hai."}
        if btype == "KOTAK_NEO":
            if not (api_key and mpin):
                return {"ok": False, "msg": "Kotak Neo ke liye Consumer Key (Token) aur MPIN zaroori hai."}
            if totp:
                return UniversalBrokerEngine._kotak_login_cached(cid, api_key, mpin, totp, force=True)
            return {"ok": False, "msg": f"Kotak Neo ({cid}) details saved, par login test nahi hua. LIVE ke liye TOTP Secret add karein."}
        if btype == "ANGEL_ONE":
            if not (api_key and mpin and totp):
                return {"ok": False, "msg": "Angel One ke liye API Key, MPIN aur TOTP Secret zaroori hai."}
        elif not access_token:
            return {"ok": False, "msg": f"{btype} ke liye API Key / Access Token daalein."}
        return {"ok": False, "msg": f"{btype} ({cid}) details saved, par LIVE login verify nahi hua. LIVE orders sirf Kotak Neo se."}

    @staticmethod
    def place_live_order(broker: dict, symbol: str, side: str, qty: int, price: float, product: str = "NRML",
                         order_type: str = "MKT", trigger: float = 0.0) -> dict:
        """order_type: MKT | L (limit, price) | SL (trigger + limit price) | SL-M (sirf trigger)."""
        btype = str(broker.get("broker_type", "")).upper()
        cid = str(broker.get("client_id", "")).strip()
        api_key = str(broker.get("api_key", "")).strip()
        mpin = str(broker.get("mpin", "")).strip()
        totp = str(broker.get("totp_secret", "")).strip()
        side = str(side).upper()
        symbol = str(symbol or "").strip()
        try:
            qty = int(qty)
        except Exception:
            return {"status": "FAILED", "msg": "Qty galat hai."}
        if side not in ("BUY", "SELL"):
            return {"status": "FAILED", "msg": "Side BUY ya SELL hona chahiye."}
        product = str(product or "NRML").upper()
        if product not in ("MIS", "NRML"):
            return {"status": "FAILED", "msg": "Product MIS (Intraday) ya NRML (Overnight) hona chahiye."}
        if not _SYMBOL_RE.match(symbol):
            return {"status": "FAILED", "msg": "Symbol galat hai."}
        order_type = str(order_type or "MKT").upper()
        if order_type not in ORDER_TYPES:
            return {"status": "FAILED", "msg": f"Order type {order_type} galat hai."}
        pr = tick_round(price, up=(side == "BUY")) if order_type in ("L", "SL") else 0.0
        tp = tick_round(trigger, up=(side == "BUY")) if order_type in ("SL", "SL-M") else 0.0
        if order_type in ("L", "SL") and pr <= 0:
            return {"status": "FAILED", "msg": "Limit order ke liye bhav chahiye."}
        if order_type in ("SL", "SL-M") and tp <= 0:
            return {"status": "FAILED", "msg": "SL order ke liye trigger bhav chahiye."}
        if qty <= 0 or qty > MAX_ORDER_QTY:
            return {"status": "FAILED", "msg": f"Qty 1 se {MAX_ORDER_QTY} ke beech honi chahiye."}
        if btype != "KOTAK_NEO":
            return {"status": "FAILED", "msg": f"{btype} ke LIVE orders abhi supported nahi hain. Kotak Neo use karein ya PAPER mode."}
        if not (api_key and mpin and totp):
            return {"status": "FAILED", "msg": "Kotak Live Order ke liye TOTP Secret zaroori hai."}
        info = UniversalBrokerEngine.get_option_info(symbol)
        if not info:
            return {"status": "FAILED", "msg": f"{symbol}: Kotak scrip master me contract nahi mila (ya abhi load nahi hua). Order nahi bheja."}
        if qty % info["lot"] != 0:
            return {"status": "FAILED", "msg": f"Qty {qty} lot size {info['lot']} ka multiple nahi hai."}

        jdata = {
            "am": "NO",
            "pr": f"{pr:.2f}" if pr else "0",
            "es": info["seg"],
            "mp": "0",
            "pc": product,  # MIS = Intraday, NRML = Overnight (exit bhi usi product se hota hai)
            "pf": "N",
            "dq": "0",
            "pt": order_type,
            "qt": str(qty),
            "rt": "DAY",
            "tp": f"{tp:.2f}" if tp else "0",
            "ts": info["ts"],
            "tt": "B" if side == "BUY" else "S",
            "os": ORDER_SOURCE,
        }
        last_msg = "Order failed"
        for attempt in (0, 1):
            login = UniversalBrokerEngine._kotak_login_cached(cid, api_key, mpin, totp, force=bool(attempt))
            if not login.get("ok"):
                return {"status": "FAILED", "msg": login.get("msg")}
            headers = {
                "Authorization": api_key,
                "Auth": login["session_token"],
                "Sid": login["sid"],
                "neo-fin-key": "neotradeapi",
                "Content-Type": "application/x-www-form-urlencoded",
            }
            try:
                r = _HTTP.post(
                    f"{login['base_url'].rstrip('/')}/quick/order/rule/ms/place",
                    headers=headers,
                    data={"jData": json.dumps(jdata)},
                    timeout=10,
                )
            except Exception as e:
                return {"status": "FAILED", "msg": f"UNCERTAIN ({str(e)[:50]}): broker app me order check karein, dobara mat lagayein."}
            try:
                resp = r.json() if r.text else {}
            except ValueError:
                resp = {}
            if r.status_code == 200 and resp.get("stat") == "Ok":
                return {"status": "SENT", "order_id": resp.get("nOrdNo") or resp.get("nordNo") or "KOTAK_OK",
                        "order_type": order_type, "price": pr, "trigger": tp}
            emsg = str(resp.get("emsg") or "")
            last_msg = emsg or f"HTTP {r.status_code}"
            session_bad = r.status_code in (401, 403) or any(w in emsg.lower() for w in ("session", "token", "unauthor", "expired"))
            if attempt == 0 and session_bad:
                continue
            break
        return {"status": "FAILED", "msg": last_msg}

    @staticmethod
    def _kotak_ctx(broker: dict):
        login = UniversalBrokerEngine._login_for(broker)
        if not login.get("ok"):
            return None, None
        hdr = {"Authorization": str(broker.get("api_key", "")).strip(), "Auth": login["session_token"],
               "Sid": login["sid"], "neo-fin-key": "neotradeapi"}
        return login, hdr

    @staticmethod
    def order_status(broker: dict, order_id: str) -> dict:
        """Order ka asli haal Kotak Order Book se: status, bharav bhav (avg), kitna bhara, reject wajah.
        status: COMPLETE / REJECTED / CANCELLED / TRIGGER_PENDING / OPEN / UNKNOWN (UNKNOWN = pata nahi — kuch pakka mat maano)."""
        out = {"found": False, "status": "UNKNOWN", "avg": 0.0, "filled": 0, "qty": 0, "reason": ""}
        if not order_id or order_id == "KOTAK_OK":
            return out
        login, hdr = UniversalBrokerEngine._kotak_ctx(broker)
        if not login:
            out["reason"] = "Kotak login nahi"
            return out
        try:
            r = _HTTP.get(f"{login['base_url'].rstrip('/')}/quick/user/orders", headers=hdr, timeout=6)
            body = r.json() if r.status_code == 200 and r.text else {}
        except Exception as e:
            out["reason"] = f"Order book error: {type(e).__name__}"
            return out

        def walk(o, d=0):
            if d > 6:
                return None
            if isinstance(o, dict):
                if str(o.get("nOrdNo") or o.get("nordNo") or "") == str(order_id):
                    return o
                for v in o.values():
                    hit = walk(v, d + 1)
                    if hit:
                        return hit
            elif isinstance(o, list):
                for v in o:
                    hit = walk(v, d + 1)
                    if hit:
                        return hit
            return None
        o = walk(body)
        if not o:
            out["reason"] = "Order book me order nahi mila"
            return out

        def f(*keys):
            for k in keys:
                try:
                    if o.get(k) not in (None, ""):
                        return float(o.get(k))
                except (TypeError, ValueError):
                    continue
            return 0.0
        out.update(found=True, status=_norm_status(o.get("ordSt") or o.get("stat")), avg=round(f("avgPrc", "avgPrice"), 2),
                   filled=int(f("fldQty", "filledQty")), qty=int(f("qty", "ordQty")),
                   reason=str(o.get("rejRsn") or o.get("rejReason") or "")[:120])
        if out["status"] == "COMPLETE" and out["filled"] == 0:
            out["filled"] = out["qty"]
        return out

    @staticmethod
    def cancel_order(broker: dict, order_id: str) -> dict:
        """Khula order cancel. ok=True sirf jab Kotak 'Ok' bole — phir bhi asli haal order_status se pakka karein."""
        if not order_id or order_id == "KOTAK_OK":
            return {"ok": False, "msg": "Order ID nahi"}
        login, hdr = UniversalBrokerEngine._kotak_ctx(broker)
        if not login:
            return {"ok": False, "msg": "Kotak login nahi"}
        hdr = dict(hdr, **{"Content-Type": "application/x-www-form-urlencoded"})
        try:
            r = _HTTP.post(f"{login['base_url'].rstrip('/')}/quick/order/cancel", headers=hdr,
                           data={"jData": json.dumps({"on": str(order_id), "am": "NO"})}, timeout=8)
            resp = r.json() if r.text.strip().startswith("{") else {}
        except Exception as e:
            return {"ok": False, "msg": f"UNCERTAIN cancel ({type(e).__name__})"}
        if r.status_code == 200 and resp.get("stat") == "Ok":
            return {"ok": True, "msg": "cancel bheja"}
        return {"ok": False, "msg": str(resp.get("emsg") or f"HTTP {r.status_code}")[:100]}


# ======================================================================== KOTAK LIVE WEBSOCKET FEED
# Kotak Neo "native_batch" market-data websocket (Kotak ki official developer guide ke hisaab se).
# Bina naye package ke: chhota websocket client (ssl + socket). Index har tick, option LTP har tick.
import socket as _socket
import ssl as _ssl
from urllib.parse import urlparse as _urlparse

_EX_ENUM = {"nse_cm": 1, "nse_fo": 2, "cde_fo": 3, "nse_com": 4, "bse_cm": 5, "bse_fo": 6,
            "bse_cd": 7, "bse_co": 8, "mcx_fo": 9, "ncd_co": 10}
_IDX_NAMES = {"NIFTY 50": "NIFTY", "NIFTY BANK": "BANKNIFTY", "NIFTY FIN SERVICE": "FINNIFTY", "SENSEX": "SENSEX"}
_IDX_TOKENS = {26000: "NIFTY", 26009: "BANKNIFTY", 26037: "FINNIFTY"}
_IDX_SUBS = "nse_cm|Nifty 50,nse_cm|Nifty Bank,nse_cm|Nifty Fin Service,bse_cm|SENSEX"


class _MiniWS:
    def __init__(self, url, timeout=10):
        u = _urlparse(url)
        self.host = u.hostname
        port = u.port or (443 if u.scheme == "wss" else 80)
        path = (u.path or "/") + (("?" + u.query) if u.query else "")
        raw = _socket.create_connection((self.host, port), timeout=timeout)
        if u.scheme == "wss":
            raw = _ssl.create_default_context().wrap_socket(raw, server_hostname=self.host)
        self.sock = raw
        key = base64.b64encode(os.urandom(16)).decode()
        req = (f"GET {path} HTTP/1.1\r\nHost: {self.host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n")
        self.sock.sendall(req.encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("Handshake band")
            buf += chunk
            if len(buf) > 65536:
                raise ConnectionError("Handshake bahut bada")
        head, self._rest = buf.split(b"\r\n\r\n", 1)
        if b" 101 " not in head.split(b"\r\n", 1)[0]:
            raise ConnectionError("Handshake fail: " + head.split(b"\r\n", 1)[0].decode(errors="ignore")[:60])
        self._lock = threading.Lock()

    def _recv_exact(self, n):
        out = b""
        if self._rest:
            out, self._rest = self._rest[:n], self._rest[n:]
        while len(out) < n:
            chunk = self.sock.recv(n - len(out))
            if not chunk:
                raise ConnectionError("Socket band")
            out += chunk
        return out

    def send(self, data, opcode=1):
        if isinstance(data, str):
            data = data.encode()
        hdr = bytearray([0x80 | opcode])
        n = len(data)
        if n < 126:
            hdr.append(0x80 | n)
        elif n < 65536:
            hdr.append(0x80 | 126); hdr += struct.pack(">H", n)
        else:
            hdr.append(0x80 | 127); hdr += struct.pack(">Q", n)
        mask = os.urandom(4)
        hdr += mask
        body = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        with self._lock:
            self.sock.sendall(bytes(hdr) + body)

    def recv(self):
        """(opcode, payload). Ping ka pong apne aap; continuation frame jod deta hai."""
        msg, first_op = b"", None
        while True:
            b1, b2 = self._recv_exact(2)
            fin, op = b1 & 0x80, b1 & 0x0F
            n = b2 & 0x7F
            if n == 126:
                n = struct.unpack(">H", self._recv_exact(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._recv_exact(8))[0]
            mask = self._recv_exact(4) if b2 & 0x80 else None
            payload = self._recv_exact(n) if n else b""
            if mask:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if op == 9:
                self.send(payload, opcode=10)
                continue
            if op == 10:
                continue
            if op == 8:
                raise ConnectionError("Server ne close kiya")
            if op in (1, 2):
                first_op, msg = op, payload
            else:
                msg += payload
            if fin:
                return first_op or 2, msg

    def settimeout(self, t):
        self.sock.settimeout(t)

    def close(self):
        try:
            self.send(b"", opcode=8)
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass


class KotakFeed:
    _lock = threading.Lock()
    _want = set()          # "nse_fo|12345"
    _sent = set()
    _ltp = {}              # token(str) -> (ts, ltp)
    _idx = {}              # "NIFTY" -> (ts, value, pct)
    status = {"state": "OFF", "msg": "Shuru nahi hua", "ticks": 0, "last": 0.0, "since": 0.0}
    _thread = None

    @classmethod
    def want(cls, seg, token, cap=200):
        """cap: option chain 150 tak hi le — baaki jagah khule trade ke contract ke liye bachi rahe."""
        if seg and token:
            with cls._lock:
                if len(cls._want) < cap:
                    cls._want.add(f"{seg}|{token}")

    @classmethod
    def ltp(cls, token, max_age=3.0):
        hit = cls._ltp.get(str(token))
        if hit and time.time() - hit[0] < max_age:
            return hit[1]
        return None

    @classmethod
    def index(cls, max_age=5.0):
        now = time.time()
        return {k: v[1] for k, v in cls._idx.items() if now - v[0] < max_age}

    @classmethod
    def start(cls, get_broker, should_run):
        if cls._thread and cls._thread.is_alive():
            return
        cls._thread = threading.Thread(target=cls._loop, args=(get_broker, should_run), daemon=True, name="vt-kotak-ws")
        cls._thread.start()

    @classmethod
    def _loop(cls, get_broker, should_run):
        fails = 0
        while True:
            try:
                if not should_run():
                    cls.status.update(state="SLEEP", msg="Market band — live feed ruka hai")
                    time.sleep(30)
                    continue
                broker = get_broker()
                if not broker:
                    cls.status.update(state="OFF", msg="Kotak demat ON nahi")
                    time.sleep(30)
                    continue
                login = UniversalBrokerEngine._login_for(broker)
                if not login.get("ok") or not login.get("feed_url"):
                    cls.status.update(state="ERROR", msg="Login/feedUrl nahi mila: " + str(login.get("msg", ""))[:60])
                    time.sleep(60)
                    continue
                cls._session(login, should_run)
                fails = 0
            except Exception as e:
                fails += 1
                cls.status.update(state="ERROR", msg=f"{type(e).__name__}: {str(e)[:70]}")
                if fails >= 5:  # baar-baar fail = session purana ho sakta hai — ek hi baar naya login (limit ke andar)
                    with _cache_lock:
                        _login_cache.clear()
                    fails = 0
            time.sleep(min(120, 10 + fails * 20))

    @classmethod
    def _session(cls, login, should_run):
        url = login["feed_url"].replace("https://", "wss://").replace("http://", "ws://")
        cls.status.update(state="CONNECTING", msg="Kotak live feed se jud raha hai...")
        ws = _MiniWS(url)
        try:
            ws.send(json.dumps({"user": login.get("ucc", ""), "auth": login["sid"], "format": "native_batch",
                                "source": ORDER_SOURCE, "sdk_version": 1, "sdk_date": "2026-01-01"}))
            dividers, authed = {}, False
            ws.settimeout(1.0)
            last_ping = time.time()
            with cls._lock:
                cls._sent = set()
            while should_run():
                if authed:
                    with cls._lock:
                        new = list(cls._want - cls._sent)
                    if new:
                        ws.send(json.dumps({"event": "subscribeScripsLite", "inputtoken": ",".join(new[:100])}))
                        with cls._lock:
                            cls._sent.update(new[:100])
                if time.time() - last_ping > 25:
                    ws.send(b"vt", opcode=9)
                    last_ping = time.time()
                try:
                    op, data = ws.recv()
                except _socket.timeout:
                    if time.time() - (cls.status.get("last") or cls.status.get("since") or time.time()) > 120:
                        raise ConnectionError("2 min se koi tick nahi")
                    continue
                if op == 1:
                    try:
                        m = json.loads(data.decode(errors="ignore"))
                    except ValueError:
                        continue
                    code = m.get("message_code")
                    if code == 1117 or (code == 1119 and m.get("exchanges")):
                        if str(m.get("format", "native_batch")) != "native_batch":
                            raise ConnectionError("Feed format native_batch nahi")
                        for name, val in (m.get("exchanges") or {}).items():
                            en = _EX_ENUM.get(str(name).lower())
                            if en is not None:
                                try:
                                    dividers[en] = float((val or {}).get("divider") or 100)
                                except (TypeError, ValueError, AttributeError):
                                    dividers[en] = 100.0
                        if code == 1117 and not authed:
                            authed = True
                            ws.send(json.dumps({"event": "subscribeIndices", "inputtoken": _IDX_SUBS}))
                            cls.status.update(state="LIVE", msg="Kotak live tick feed chalu ✅", since=time.time())
                    elif code == 1120:
                        raise ConnectionError("Feed auth fail (1120)")
                    continue
                cls._parse(data, dividers)
        finally:
            ws.close()
            cls.status.update(state="SLEEP" if not should_run() else "RECONNECT", msg="Feed band / dobara judega")

    @classmethod
    def _parse(cls, msg, dividers):
        off, now = 0, time.time()
        while off + 9 <= len(msg):
            n = struct.unpack_from("<H", msg, off)[0]
            if n < 9 or off + n > len(msg):
                break
            pkt = msg[off:off + n]
            off += n
            code = struct.unpack_from("<H", pkt, 2)[0]
            ex = struct.unpack_from("<b", pkt, 4)[0]
            level = pkt[5]
            div = dividers.get(ex, 100.0) or 100.0
            try:
                if code == 7207 and len(pkt) >= 87:
                    token = struct.unpack_from("<I", pkt, 9)[0]
                    val = struct.unpack_from("<i", pkt, 29)[0] / div
                    pct = struct.unpack_from("<i", pkt, 49)[0] / 100.0
                    name = pkt[66:87].split(b"\x00", 1)[0].decode(errors="ignore").strip().upper()
                    key = _IDX_NAMES.get(name) or _IDX_TOKENS.get(token) or ("SENSEX" if "SENSEX" in name else None)
                    if key and val > 0:
                        cls._idx[key] = (now, round(val, 2), round(pct, 2))
                        cls.status["ticks"] += 1
                        cls.status["last"] = now
                elif code == 7208 and level == 1 and len(pkt) >= 25:
                    token = struct.unpack_from("<I", pkt, 9)[0]
                    ltp = struct.unpack_from("<I", pkt, 21)[0] / div
                    if ltp > 0:
                        cls._ltp[str(token)] = (now, round(ltp, 2))
                        _ltp_cache[str(token)] = (now, round(ltp, 2))
                        cls.status["ticks"] += 1
                        cls.status["last"] = now
            except struct.error:
                continue
