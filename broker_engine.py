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
_CACHE_TTL = 15 * 60

IST = timezone(timedelta(hours=5, minutes=30))
INDEX_SEGMENT = {"NIFTY": "nse_fo", "BANKNIFTY": "nse_fo", "FINNIFTY": "nse_fo", "SENSEX": "bse_fo"}
ORDER_SOURCE = "NEOTRADEAPI"

_scrip = {}
_scrip_lock = threading.Lock()
_ltp_cache = {}
_OPT_RE = re.compile(r"^(NIFTY|BANKNIFTY|FINNIFTY|SENSEX)\s+(\d{3,6})\s+(CE|PE)$")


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
            }
        except Exception as e:
            return {"ok": False, "msg": f"Kotak Server Error: {str(e)[:80]}"}

    @staticmethod
    def _kotak_login_cached(cid, consumer_key, mpin, totp_secret, force=False) -> dict:
        ck = hashlib.sha256(f"{cid}|{consumer_key}".encode()).hexdigest()
        with _cache_lock:
            hit = _login_cache.get(ck)
            if hit and not force and time.time() - hit[0] < _CACHE_TTL:
                return hit[1]
        res = UniversalBrokerEngine._kotak_live_login(cid, consumer_key, mpin, totp_secret)
        with _cache_lock:
            if res.get("ok"):
                _login_cache[ck] = (time.time(), res)
            else:
                _login_cache.pop(ck, None)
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
        net = None
        for key in ("Net", "net", "NetAvailable", "AvailableMargin", "availableMargin", "CollateralValue", "Collateral"):
            try:
                if key in flat and float(flat[key]) == float(flat[key]):
                    net = round(float(flat[key]), 2)
                    break
            except (TypeError, ValueError):
                continue
        return {"ok": net is not None, "net": net, "keys": sorted(flat)[:25],
                "msg": f"Fund: Rs.{net}" if net is not None else f"Fund ka number pehchana nahi gaya (fields: {', '.join(sorted(flat)[:8])})"}

    @staticmethod
    def get_index_ltp(broker: dict) -> dict:
        """Chart ke liye index ka live bhav Kotak se (har 2 sec). Sirf dikhane ke liye — trading isse nahi badalti."""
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
    def place_live_order(broker: dict, symbol: str, side: str, qty: int, price: float, product: str = "NRML") -> dict:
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
            "pr": "0",
            "es": info["seg"],
            "mp": "0",
            "pc": product,  # MIS = Intraday, NRML = Overnight (exit bhi usi product se hota hai)
            "pf": "N",
            "dq": "0",
            "pt": "MKT",
            "qt": str(qty),
            "rt": "DAY",
            "tp": "0",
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
                return {"status": "SENT", "order_id": resp.get("nOrdNo") or resp.get("nordNo") or "KOTAK_OK"}
            emsg = str(resp.get("emsg") or "")
            last_msg = emsg or f"HTTP {r.status_code}"
            session_bad = r.status_code in (401, 403) or any(w in emsg.lower() for w in ("session", "token", "unauthor", "expired"))
            if attempt == 0 and session_bad:
                continue
            break
        return {"status": "FAILED", "msg": last_msg}
