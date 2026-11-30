import os
import json
import time
import gzip
import random
import hashlib
import sqlite3
import threading
import requests
import xml.etree.ElementTree as ET
from functools import wraps
from datetime import datetime, timezone, timedelta
from flask import Flask, render_template, request, jsonify, session, make_response
from broker_engine import UniversalBrokerEngine
from ai_agent import VajraMultiRoleAgent

try:
    import firebase_admin
    from firebase_admin import credentials, firestore
except ImportError:
    firebase_admin = None

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "vajratrade_ai_universal_secret_2026")
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(hours=24)

IST = timezone(timedelta(hours=5, minutes=30))
DB_PATH = os.environ.get("DB_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "vajratrade_universal.db"))

fs_db = None
_mem_cache = {}
_db_lock = threading.Lock()
_otp_store = {"code": None, "expires": 0, "attempts": 0}

_fb_key_raw = os.environ.get("FIREBASE_KEY", "").strip()
if _fb_key_raw and firebase_admin is not None:
    try:
        cred_dict = json.loads(_fb_key_raw)
        if not firebase_admin._apps:
            firebase_admin.initialize_app(credentials.Certificate(cred_dict))
        fs_db = firestore.client()
    except Exception as e:
        print(f"Firebase init failed: {e}")
        fs_db = None


def now_ist():
    return datetime.now(IST)


def hash_pin(pin: str) -> str:
    return hashlib.sha256(("VT_UNI_SALT_99_" + str(pin)).encode("utf-8")).hexdigest()


def fast_api_response(ttl_seconds=1.0):
    def decorator(fn):
        cache = {}
        @wraps(fn)
        def wrapper(*args, **kwargs):
            key = f"{request.path}?{request.query_string.decode('utf-8', errors='ignore')}"
            now = time.time()
            if request.method == "GET" and key in cache:
                cached_body, cached_status, cached_headers, ts = cache[key]
                if now - ts < ttl_seconds:
                    resp = make_response(cached_body, cached_status)
                    resp.headers.update(cached_headers)
                    resp.headers["X-Cache"] = "HIT"
                    return resp

            resp = make_response(fn(*args, **kwargs))
            raw = resp.get_data()
            if len(raw) > 512 and "gzip" in request.headers.get("Accept-Encoding", ""):
                resp.set_data(gzip.compress(raw, compresslevel=5))
                resp.headers["Content-Encoding"] = "gzip"
                resp.headers["Vary"] = "Accept-Encoding"
            resp.headers["X-Cache"] = "MISS"
            if request.method == "GET" and resp.status_code == 200:
                cache[key] = (resp.get_data(), resp.status_code, dict(resp.headers), now)
            return resp
        return wrapper
    return decorator


def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("CREATE TABLE IF NOT EXISTS kv_store (k TEXT PRIMARY KEY, v TEXT)")
    conn.commit()
    conn.close()


def db_get(key, default):
    with _db_lock:
        if key in _mem_cache:
            try:
                return json.loads(_mem_cache[key])
            except Exception:
                return default
        if fs_db is not None:
            try:
                doc = fs_db.collection("vajratrade_store").document(key).get()
                if doc.exists:
                    raw = doc.to_dict().get("v")
                    if raw is not None:
                        _mem_cache[key] = raw
                        return json.loads(raw)
                return default
            except Exception as e:
                print(f"Firestore read error ({key}): {e}")
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("SELECT v FROM kv_store WHERE k = ?", (key,))
        row = c.fetchone()
        conn.close()
        if row:
            try:
                _mem_cache[key] = row[0]
                return json.loads(row[0])
            except Exception:
                return default
        return default


def db_set(key, value):
    raw = json.dumps(value, ensure_ascii=False)
    with _db_lock:
        _mem_cache[key] = raw
        if fs_db is not None:
            try:
                fs_db.collection("vajratrade_store").document(key).set({"v": raw})
            except Exception as e:
                print(f"Firestore write error ({key}): {e}")
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute("REPLACE INTO kv_store (k, v) VALUES (?, ?)", (key, raw))
        conn.commit()
        conn.close()


init_db()

DEFAULT_SETTINGS = {
    "mode": "PAPER",
    "allow_24x7": True,
    "news_guard": True,
    "ai_dynamic_risk": True,
    "market_open": "09:15",
    "market_close": "15:15",
    "daily_capital": 5000.0,
    "daily_profit_target": 1500.0,
    "daily_max_loss": 500.0,
    "stop_loss_pct": 6.0,
    "target_pct": 18.0,
    "trailing_sl_pct": 3.0,
    "breakeven_lock": True,
    "strategies": {
        "vwap_supertrend": {"name": "VWAP + Supertrend Momentum", "inst": "NIFTY", "lot": 75, "enabled": True},
        "oi_breakout": {"name": "Option Chain OI Breakout", "inst": "BANKNIFTY", "lot": 30, "enabled": True},
        "rsi_ema": {"name": "RSI + EMA Scalping", "inst": "FINNIFTY", "lot": 65, "enabled": True},
        "auto_hedge": {"name": "Sensex Momentum Scalp", "inst": "SENSEX", "lot": 20, "enabled": True}
    }
}

DEFAULT_BROKERS = [
    {"id": "BRK_DEMO_1", "broker_type": "ANGEL_ONE", "broker_name": "Angel One (SmartAPI)", "account_label": "Angel Demo", "client_id": "A90124", "trade_permission": False, "verified": False}
]

ENV_USER = os.environ.get("VAJRA_LOGIN_ID", "").strip()
ENV_PIN = os.environ.get("VAJRA_LOGIN_PIN", "").strip()
if ENV_USER and ENV_PIN:
    if not db_get("auth", {}).get("registered"):
        db_set("auth", {
            "registered": True, "name": os.environ.get("VAJRA_USER_NAME", "Trader"),
            "loginId": ENV_USER, "pinHash": hash_pin(ENV_PIN), "failedAttempts": 0, "lockUntil": 0
        })

if db_get("settings", None) is None:
    db_set("settings", DEFAULT_SETTINGS)
if db_get("brokers", None) is None:
    db_set("brokers", DEFAULT_BROKERS)

saved_engine = db_get("engine_state", {})

state_lock = threading.Lock()
runtime = {
    "auto_armed": bool(saved_engine.get("auto_armed", False)),
    "running": False,
    "status_text": saved_engine.get("status_text", "STOPPED"),
    "realized_pnl": round(float(saved_engine.get("realized_pnl", 0.0)), 2),
    "unrealized_pnl": 0.0,
    "open_positions": saved_engine.get("open_positions", []) if isinstance(saved_engine.get("open_positions"), list) else [],
    "tick_counter": 0,
    "last_tick_ts": 0.0,
    "last_entry_ts": 0.0,
    "logs": [{"time": now_ist().strftime("%H:%M:%S"), "level": "INFO", "msg": f"VajraTrade Pro AI Ready ({'Firebase DB' if fs_db else 'Local DB'})."}],
    "ticks": {"NIFTY": 25607.20, "BANKNIFTY": 52180.50, "FINNIFTY": 23840.15, "SENSEX": 84120.40},
    "prev_ticks": {"NIFTY": 25607.20, "BANKNIFTY": 52180.50, "FINNIFTY": 23840.15, "SENSEX": 84120.40},
    "tick_changes": {"NIFTY": 0.25, "BANKNIFTY": 0.18, "FINNIFTY": -0.12, "SENSEX": 0.22},
    "market_intel": {
        "gift_nifty": "+0.25%",
        "us_nasdaq": "+0.42%",
        "india_vix": 13.8,
        "crude_oil": "$71.40 (-0.3%)",
        "usd_inr": "₹84.45",
        "sentiment": "BULLISH",
        "ai_score": 62,
        "ai_note": "Scanning Indian & Global markets for real study...",
        "headline": "Market data syncing with live feeds...",
        "news_list": [],
        "last_updated": "--:--"
    }
}

if runtime["open_positions"]:
    runtime["unrealized_pnl"] = round(sum(float(p.get("pnl", 0.0)) for p in runtime["open_positions"]), 2)


def persist_engine_state_locked():
    db_set("engine_state", {
        "auto_armed": runtime["auto_armed"],
        "status_text": runtime["status_text"],
        "realized_pnl": runtime["realized_pnl"],
        "open_positions": runtime["open_positions"][:10],
        "saved_at": now_ist().strftime("%H:%M:%S")
    })


BULL_WORDS = ("rally", "surge", "gain", "high", "bull", "jump", "fii buy", "rate cut", "growth", "strong", "positive", "up")
BEAR_WORDS = ("crash", "fall", "drop", "plunge", "bear", "war", "inflation", "fii sell", "rate hike", "weak", "slump", "down", "tariff")

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "application/json,text/plain,*/*"
}


def add_log(msg, level="INFO"):
    runtime["logs"].insert(0, {"time": now_ist().strftime("%H:%M:%S"), "level": level, "msg": msg})
    runtime["logs"] = runtime["logs"][:80]


def map_yahoo_symbol(sym):
    u = str(sym).upper().strip()
    mapping = {
        "NIFTY": "^NSEI",
        "BANKNIFTY": "^NSEBANK",
        "FINNIFTY": "NIFTY_FIN_SERVICE.NS",
        "SENSEX": "^BSESN"
    }
    if u in mapping:
        return mapping[u]
    if u.endswith(".NS") or u.endswith(".BO") or u.startswith("^"):
        return u
    return u + ".NS"


def fetch_yahoo_quote(symbol):
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        try:
            url = f"https://{host}/v8/finance/chart/{symbol}?interval=1d&range=5d"
            r = requests.get(url, headers=HTTP_HEADERS, timeout=6)
            if r.status_code == 200:
                meta = r.json()["chart"]["result"][0]["meta"]
                price = meta.get("regularMarketPrice")
                prev = meta.get("chartPreviousClose") or meta.get("previousClose") or price
                if price:
                    chg_pct = round(((price - prev) / prev) * 100.0, 2) if prev else 0.0
                    return round(float(price), 2), chg_pct
        except Exception:
            continue
    return None, None


def fetch_nse_indices():
    out = {}
    try:
        s = requests.Session()
        s.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=5)
        r = s.get("https://www.nseindia.com/api/allIndices", headers=HTTP_HEADERS, timeout=6)
        if r.status_code == 200:
            for item in r.json().get("data", []):
                idx = item.get("index")
                last = item.get("last")
                pchg = item.get("percentChange")
                if idx == "NIFTY 50" and last:
                    out["NIFTY"] = (round(float(last), 2), round(float(pchg or 0), 2))
                elif idx == "NIFTY BANK" and last:
                    out["BANKNIFTY"] = (round(float(last), 2), round(float(pchg or 0), 2))
                elif idx == "NIFTY FINANCIAL SERVICES" and last:
                    out["FINNIFTY"] = (round(float(last), 2), round(float(pchg or 0), 2))
                elif idx == "INDIA VIX" and last:
                    out["VIX"] = (round(float(last), 2), round(float(pchg or 0), 2))
    except Exception:
        pass
    return out


def fetch_live_news():
    items = []
    urls = [
        "https://news.google.com/rss/search?q=NIFTY+OR+Sensex+OR+RBI+stock+market+India&hl=en-IN&gl=IN&ceid=IN:en",
        "https://news.google.com/rss/search?q=US+Fed+OR+Nasdaq+OR+Crude+Oil+global+markets&hl=en-IN&gl=IN&ceid=IN:en"
    ]
    seen = set()
    for url in urls:
        try:
            r = requests.get(url, headers=HTTP_HEADERS, timeout=6)
            if r.status_code == 200:
                root = ET.fromstring(r.content)
                for item in root.findall(".//item")[:5]:
                    title = item.find("title").text if item.find("title") is not None else ""
                    pub = item.find("pubDate").text if item.find("pubDate") is not None else ""
                    if title and title not in seen:
                        seen.add(title)
                        items.append({"title": title, "time": pub[:16]})
        except Exception:
            pass
    return items[:8]


def real_market_data_loop():
    symbols = {
        "NIFTY": "^NSEI",
        "BANKNIFTY": "^NSEBANK",
        "FINNIFTY": "NIFTY_FIN_SERVICE.NS",
        "SENSEX": "^BSESN"
    }
    while True:
        try:
            updated_ticks = {}
            updated_chgs = {}
            nifty_chg = None

            for name, ysym in symbols.items():
                p, chg = fetch_yahoo_quote(ysym)
                if p:
                    updated_ticks[name] = p
                    updated_chgs[name] = chg if chg is not None else 0.0
                    if name == "NIFTY":
                        nifty_chg = chg

            nse_data = fetch_nse_indices() if len(updated_ticks) < 3 else {}
            for k in ("NIFTY", "BANKNIFTY", "FINNIFTY"):
                if k not in updated_ticks and k in nse_data:
                    updated_ticks[k] = nse_data[k][0]
                    updated_chgs[k] = nse_data[k][1]
                    if k == "NIFTY" and nifty_chg is None:
                        nifty_chg = nse_data[k][1]

            vix_p, _ = fetch_yahoo_quote("^INDIAVIX")
            if not vix_p and "VIX" in nse_data:
                vix_p = nse_data["VIX"][0]

            _, nas_chg = fetch_yahoo_quote("^IXIC")
            crude_p, crude_chg = fetch_yahoo_quote("CL=F")
            usdinr_p, _ = fetch_yahoo_quote("INR=X")
            news_items = fetch_live_news()

            news_score = 0
            for n in news_items:
                tl = n["title"].lower()
                if any(w in tl for w in BULL_WORDS):
                    news_score += 5
                if any(w in tl for w in BEAR_WORDS):
                    news_score -= 5

            with state_lock:
                for k, v in updated_ticks.items():
                    old_val = runtime["ticks"].get(k)
                    if old_val:
                        runtime["prev_ticks"][k] = old_val
                    runtime["ticks"][k] = v
                for k, c in updated_chgs.items():
                    runtime["tick_changes"][k] = c
                if vix_p:
                    runtime["market_intel"]["india_vix"] = vix_p
                if nas_chg is not None:
                    runtime["market_intel"]["us_nasdaq"] = f"{'+' if nas_chg >= 0 else ''}{nas_chg}%"
                if nifty_chg is not None:
                    runtime["market_intel"]["gift_nifty"] = f"{'+' if nifty_chg >= 0 else ''}{nifty_chg}%"
                if crude_p:
                    runtime["market_intel"]["crude_oil"] = f"${crude_p} ({'+' if (crude_chg or 0) >= 0 else ''}{crude_chg or 0}%)"
                if usdinr_p:
                    runtime["market_intel"]["usd_inr"] = f"₹{usdinr_p}"

                if news_items:
                    runtime["market_intel"]["news_list"] = news_items
                    runtime["market_intel"]["headline"] = news_items[0]["title"]

                vix_val = runtime["market_intel"]["india_vix"] or 14.0
                score = 50 + int((nifty_chg or 0) * 12) + int((nas_chg or 0) * 10) + news_score
                score = max(5, min(95, score))
                runtime["market_intel"]["ai_score"] = score

                if vix_val >= 20.0:
                    runtime["market_intel"]["sentiment"] = "HIGH_RISK"
                    runtime["market_intel"]["ai_note"] = "India VIX > 20! Heavy volatility. Study Guard protecting entries."
                elif score >= 60:
                    runtime["market_intel"]["sentiment"] = "BULLISH"
                    runtime["market_intel"]["ai_note"] = f"Study Score {score}/100: Bullish trend bias across tracked indices."
                elif score <= 40:
                    runtime["market_intel"]["sentiment"] = "BEARISH"
                    runtime["market_intel"]["ai_note"] = f"Study Score {score}/100: Bearish trend bias across tracked indices."
                else:
                    runtime["market_intel"]["sentiment"] = "NEUTRAL"
                    runtime["market_intel"]["ai_note"] = f"Study Score {score}/100: Range-bound / sideways market study active."

                runtime["market_intel"]["last_updated"] = now_ist().strftime("%H:%M:%S")
        except Exception as e:
            print(f"Market loop error: {e}")

        time.sleep(30)


def get_effective_risk(s):
    sl = float(s.get("stop_loss_pct", 6.0))
    tgt = float(s.get("target_pct", 18.0))
    tsl = float(s.get("trailing_sl_pct", 3.0))
    if not s.get("ai_dynamic_risk", True):
        return sl, tgt, tsl

    vix = runtime["market_intel"].get("india_vix") or 14.0
    sent = runtime["market_intel"].get("sentiment", "NEUTRAL")
    if vix >= 18.0 or sent == "HIGH_RISK":
        return min(sl, 4.0), min(tgt, 12.0), 2.0
    if sent in ("BULLISH", "BEARISH"):
        return min(sl, 5.5), max(tgt, 18.0), 3.0
    return min(sl, 4.5), min(tgt, 14.0), 2.5


def get_index_spot_move_pct(inst):
    cur = float(runtime["ticks"].get(inst) or 0.0)
    prev = float(runtime["prev_ticks"].get(inst) or cur)
    if cur > 0 and prev > 0 and cur != prev:
        return ((cur - prev) / prev) * 100.0
    return float(runtime["tick_changes"].get(inst) or 0.0) * 0.04


def infer_instrument_and_side(symbol):
    parts = str(symbol or "").upper().split()
    inst = parts[0] if parts else "NIFTY"
    side = parts[-1] if len(parts) >= 2 and parts[-1] in ("CE", "PE") else "CE"
    return inst, side


def pick_best_trade_opportunity(s):
    candidates = [
        {"inst": "NIFTY", "lot": 75, "step": 50},
        {"inst": "BANKNIFTY", "lot": 30, "step": 100},
        {"inst": "FINNIFTY", "lot": 65, "step": 50},
        {"inst": "SENSEX", "lot": 20, "step": 100},
    ]
    scored = []
    for c in candidates:
        inst = c["inst"]
        spot_chg = float(runtime["tick_changes"].get(inst, 0.0))
        step_move = get_index_spot_move_pct(inst)
        signal_strength = abs(spot_chg) + abs(step_move) * 10.0
        scored.append((signal_strength, spot_chg + step_move * 5.0, c))

    scored.sort(key=lambda x: x[0], reverse=True)
    _, dir_bias, best = scored[0]

    inst = best["inst"]
    step = best["step"]
    spot = runtime["ticks"].get(inst) or 25600.0
    atm = int(round(spot / step) * step)
    opt_type = "CE" if dir_bias >= 0 else "PE"
    strike = atm
    symbol = f"{inst} {strike} {opt_type}"
    return symbol, best["lot"], f"Market Study ({inst} {opt_type})"


def dispatch_order(mode, brokers, symbol, side, qty, price):
    permitted = [b for b in brokers if b.get("trade_permission")]
    if not permitted:
        return "PAPER-STUDY" if mode == "PAPER" else None
    if mode == "PAPER":
        return ", ".join(b.get("broker_name", "Demat").split()[0] for b in permitted)
    routed = []
    for b in permitted:
        res = UniversalBrokerEngine.place_live_order(b, symbol, side, qty, price)
        routed.append(f"{b.get('broker_name', 'Broker').split()[0]}:{res.get('status')}")
    return ", ".join(routed)


def close_all_locked(mode, brokers, reason):
    closed = db_get("closed_trades", [])
    for p in runtime["open_positions"]:
        dispatch_order(mode, brokers, p["symbol"], "SELL", p["qty"], p["ltp"])
        p["exit_price"] = p["ltp"]
        p["exit_time"] = now_ist().strftime("%H:%M:%S")
        p["exit_reason"] = reason
        runtime["realized_pnl"] = round(runtime["realized_pnl"] + float(p["pnl"]), 2)
        closed.insert(0, p)
    db_set("closed_trades", closed[:100])
    runtime["open_positions"] = []
    runtime["unrealized_pnl"] = 0.0
    persist_engine_state_locked()


def monitor_positions_locked(s, brokers, mode):
    unreal = 0.0
    remaining = []
    closed = db_get("closed_trades", [])
    closed_changed = False
    _, _, eff_tsl = get_effective_risk(s)

    for p in runtime["open_positions"]:
        inst, opt_type = infer_instrument_and_side(p.get("symbol"))
        spot_pct = get_index_spot_move_pct(inst)
        # Option premium sensitivity (~3.5x spot % move) with slight realistic micro-jitter
        dir_mult = 1.0 if opt_type == "CE" else -1.0
        opt_pct = (spot_pct * 3.5 * dir_mult) + random.uniform(-0.004, 0.004)
        opt_pct = max(-0.025, min(0.025, opt_pct))

        p["ltp"] = max(1.0, round(float(p["ltp"]) * (1.0 + opt_pct), 2))
        p["high_ltp"] = max(float(p.get("high_ltp", p["ltp"])), p["ltp"])
        p["pnl"] = round((p["ltp"] - float(p["entry_price"])) * int(p["qty"]), 2)

        profit_pct = ((p["ltp"] - float(p["entry_price"])) / float(p["entry_price"])) * 100.0
        if s.get("breakeven_lock", True):
            if profit_pct >= 5.0 and float(p["sl_price"]) < float(p["entry_price"]):
                p["sl_price"] = round(float(p["entry_price"]) * 1.005, 2)
                add_log(f"BREAKEVEN LOCK (+0.5%): {p['symbol']} SL -> Rs.{p['sl_price']}", "SUCCESS")
            if profit_pct >= 10.0 and float(p["sl_price"]) < round(float(p["entry_price"]) * 1.06, 2):
                p["sl_price"] = round(float(p["entry_price"]) * 1.06, 2)
                add_log(f"PROFIT LOCK (+6%): {p['symbol']} SL -> Rs.{p['sl_price']}", "SUCCESS")

        trail_pct = 2.5 if profit_pct >= 15.0 else eff_tsl
        tsl = round(float(p["high_ltp"]) * (1.0 - trail_pct / 100.0), 2)
        if tsl > float(p["sl_price"]):
            p["sl_price"] = tsl

        reason = None
        if p["ltp"] <= float(p["sl_price"]):
            reason = "PROFIT LOCK SL HIT" if float(p["sl_price"]) >= float(p["entry_price"]) else "STOP-LOSS HIT"
        elif p["ltp"] >= float(p["target_price"]):
            reason = "MAX TARGET ACHIEVED"

        if reason:
            dispatch_order(mode, brokers, p["symbol"], "SELL", p["qty"], p["ltp"])
            p["exit_price"] = p["ltp"]
            p["exit_time"] = now_ist().strftime("%H:%M:%S")
            p["exit_reason"] = reason
            runtime["realized_pnl"] = round(runtime["realized_pnl"] + float(p["pnl"]), 2)
            closed.insert(0, p)
            closed_changed = True
            add_log(f"EXIT {p['symbol']} @ Rs.{p['ltp']} ({reason}) | Study P&L: Rs.{p['pnl']}", "SUCCESS" if p["pnl"] >= 0 else "WARN")
        else:
            unreal += float(p["pnl"])
            remaining.append(p)

    if closed_changed:
        db_set("closed_trades", closed[:100])

    runtime["open_positions"] = remaining
    runtime["unrealized_pnl"] = round(unreal, 2)
    persist_engine_state_locked()


def step_engine_locked():
    runtime["last_tick_ts"] = time.time()
    s = db_get("settings", DEFAULT_SETTINGS)
    brokers = db_get("brokers", DEFAULT_BROKERS)
    mode = s.get("mode", "PAPER")

    if runtime["open_positions"]:
        monitor_positions_locked(s, brokers, mode)

    if not runtime["auto_armed"]:
        runtime["running"] = False
        if runtime["status_text"] not in ("TARGET_HIT", "KILL_SWITCH", "MARKET_CLOSED"):
            runtime["status_text"] = "STOPPED"
        return

    hm = now_ist().strftime("%H:%M")
    bypass = (mode == "PAPER" and s.get("allow_24x7", True))

    if not bypass and hm < s.get("market_open", "09:15"):
        if runtime["status_text"] != "WAITING_FOR_MARKET_OPEN":
            add_log(f"ARMED: Waiting for IST Market Open ({s.get('market_open')})...", "INFO")
        runtime["running"] = False
        runtime["status_text"] = "WAITING_FOR_MARKET_OPEN"
        return

    if not bypass and hm >= s.get("market_close", "15:15"):
        if runtime["open_positions"]:
            close_all_locked(mode, brokers, "MARKET CLOSE SQUAREOFF")
            add_log(f"Market Closed ({s.get('market_close')} IST). All positions squared-off.", "WARN")
        runtime["running"] = False
        runtime["auto_armed"] = False
        runtime["status_text"] = "MARKET_CLOSED"
        persist_engine_state_locked()
        return

    if not runtime["running"]:
        runtime["running"] = True
        runtime["status_text"] = "AUTO_RUNNING"
        add_log(f"AUTO-ENGINE STARTED ({mode} MODE | Real Market Study Active).", "SUCCESS")

    total_pnl = round(runtime["realized_pnl"] + runtime["unrealized_pnl"], 2)

    if total_pnl >= float(s.get("daily_profit_target", 1500.0)):
        close_all_locked(mode, brokers, "DAILY TARGET HIT")
        runtime["running"] = False
        runtime["auto_armed"] = False
        runtime["status_text"] = "TARGET_HIT"
        add_log(f"STUDY TARGET ACHIEVED (Rs.{total_pnl})! Engine stopped.", "SUCCESS")
        return

    if total_pnl <= -abs(float(s.get("daily_max_loss", 500.0))):
        close_all_locked(mode, brokers, "MAX LOSS KILL-SWITCH")
        runtime["running"] = False
        runtime["auto_armed"] = False
        runtime["status_text"] = "KILL_SWITCH"
        add_log(f"KILL-SWITCH HIT (Rs.{total_pnl})! All positions closed.", "ERROR")
        return

    runtime["tick_counter"] += 1
    now_ts = time.time()
    # Study cooldown: allow at most 1 new study trade every 25s and max 2 concurrent trades
    if (now_ts - runtime.get("last_entry_ts", 0.0)) >= 25.0 and len(runtime["open_positions"]) < 2:
        if s.get("news_guard", True) and runtime["market_intel"]["sentiment"] == "HIGH_RISK":
            if runtime["tick_counter"] % 15 == 0:
                add_log("STUDY GUARD: High VIX detected, pausing new entries.", "WARN")
            return

        permitted = [b for b in brokers if b.get("trade_permission")]
        if not permitted and mode != "PAPER":
            if runtime["tick_counter"] % 15 == 0:
                add_log("Allow at least 1 Demat account permission to trade.", "WARN")
            return

        symbol, lot, strat_name = pick_best_trade_opportunity(s)
        inst, _ = infer_instrument_and_side(symbol)
        if abs(float(runtime["tick_changes"].get(inst, 0.0))) < 0.05:
            return

        if not any(x["symbol"] == symbol for x in runtime["open_positions"]):
            # Realistic ATM option premium scaled to capital budget (max ~35% of daily capital per study trade)
            cap = max(1000.0, float(s.get("daily_capital", 5000.0)))
            max_trade_budget = cap * 0.35
            raw_entry = round(max_trade_budget / max(1, lot), 2)
            entry = max(25.0, min(220.0, raw_entry))
            if entry * lot > cap:
                entry = round(max_trade_budget / max(1, lot), 2)

            eff_sl, eff_tgt, _ = get_effective_risk(s)
            sl = round(entry * (1.0 - eff_sl / 100.0), 2)
            tgt = round(entry * (1.0 + eff_tgt / 100.0), 2)
            acc_tag = dispatch_order(mode, brokers, symbol, "BUY", lot, entry)
            if acc_tag:
                runtime["last_entry_ts"] = now_ts
                runtime["open_positions"].append({
                    "id": f"STD{int(time.time()*1000)}",
                    "strategy": strat_name, "broker": acc_tag, "symbol": symbol,
                    "qty": lot, "entry_price": entry, "ltp": entry,
                    "high_ltp": entry, "sl_price": sl, "target_price": tgt, "pnl": 0.0
                })
                persist_engine_state_locked()
                add_log(f"STUDY BUY [{acc_tag}] {symbol} x{lot} @ Rs.{entry} (Spot {inst} {runtime['ticks'].get(inst)})", "INFO")


def cloud_trading_loop():
    while True:
        time.sleep(1.0)
        try:
            with state_lock:
                step_engine_locked()
        except Exception as e:
            print(f"Trading loop error: {e}")


threading.Thread(target=real_market_data_loop, daemon=True).start()
threading.Thread(target=cloud_trading_loop, daemon=True).start()


def require_auth():
    return bool(session.get("authenticated"))


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/ping", methods=["GET"])
def ping():
    with state_lock:
        if runtime["auto_armed"] and (time.time() - runtime.get("last_tick_ts", 0.0) >= 1.2):
            try:
                step_engine_locked()
            except Exception:
                pass
        return jsonify({
            "status": "ALIVE",
            "ist": now_ist().strftime("%H:%M:%S"),
            "auto_armed": runtime["auto_armed"],
            "open_positions": len(runtime["open_positions"])
        })


@app.route("/api/auth/send-otp", methods=["POST"])
def api_send_otp():
    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not (bot_token and chat_id):
        return jsonify({"error": "Telegram Bot Token ya Chat ID Render par set nahi hai."}), 400
    code = f"{random.randint(100000, 999999)}"
    _otp_store["code"] = code
    _otp_store["expires"] = time.time() + 300
    _otp_store["attempts"] = 0
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            json={"chat_id": chat_id, "text": f"🔐 VajraTrade Pro Login OTP: {code}\n(Valid for 5 minutes)"},
            timeout=8
        )
        if r.status_code == 200:
            return jsonify({"status": "OK", "msg": "Telegram par 6-digit OTP bhej diya gaya hai!"})
        return jsonify({"error": f"Telegram error: {r.status_code}"}), 500
    except Exception as e:
        return jsonify({"error": str(e)[:80]}), 500


@app.route("/api/auth/verify-otp", methods=["POST"])
def api_verify_otp():
    d = request.json or {}
    otp = str(d.get("otp", "")).strip()
    if not _otp_store["code"] or time.time() > _otp_store["expires"]:
        return jsonify({"error": "OTP expire ho gaya hai. Dobara Send OTP karein."}), 401
    if _otp_store.get("attempts", 0) >= 5:
        _otp_store["code"] = None
        return jsonify({"error": "Too many wrong OTP attempts. Naya OTP bhejein."}), 429
    if otp == _otp_store["code"]:
        _otp_store["code"] = None
        _otp_store["attempts"] = 0
        session.permanent = True
        session["authenticated"] = True
        return jsonify({"status": "OK"})
    _otp_store["attempts"] = _otp_store.get("attempts", 0) + 1
    return jsonify({"error": f"Galat OTP ({_otp_store['attempts']}/5)! Dobara check karein."}), 401


@app.route("/api/chart", methods=["GET"])
@fast_api_response(ttl_seconds=3.0)
def api_chart():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    sym = request.args.get("symbol", "NIFTY").upper().strip()
    interval = request.args.get("interval", "5m")
    range_map = {"5m": "5d", "15m": "5d", "1h": "1mo", "1d": "6mo"}
    rng = range_map.get(interval, "5d")
    ysym = map_yahoo_symbol(sym)

    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        try:
            url = f"https://{host}/v8/finance/chart/{ysym}?interval={interval}&range={rng}"
            r = requests.get(url, headers=HTTP_HEADERS, timeout=8)
            if r.status_code == 200:
                data = r.json()["chart"]["result"][0]
                ts = data.get("timestamp", [])
                q = data["indicators"]["quote"][0]
                candles, volumes = [], []
                for i, t in enumerate(ts):
                    o, h, l, c = q["open"][i], q["high"][i], q["low"][i], q["close"][i]
                    v = q["volume"][i] or 0
                    if None in (o, h, l, c):
                        continue
                    t_ist = int(t) + 19800
                    candles.append({"time": t_ist, "open": round(o, 2), "high": round(h, 2), "low": round(l, 2), "close": round(c, 2)})
                    volumes.append({"time": t_ist, "value": int(v), "color": "rgba(16,185,129,0.45)" if c >= o else "rgba(239,68,68,0.45)"})
                if candles:
                    return jsonify({"ok": True, "symbol": sym, "candles": candles, "volumes": volumes})
        except Exception:
            continue

    base = runtime["ticks"].get(sym, 2500.0)
    step_sec = {"5m": 300, "15m": 900, "1h": 3600, "1d": 86400}.get(interval, 300)
    now_t = int(time.time()) + 19800
    candles, volumes = [], []
    p = base * 0.992
    for i in range(60, 0, -1):
        t = now_t - i * step_sec
        o = round(p, 2)
        c = round(o * (1 + random.uniform(-0.0025, 0.0028)), 2)
        h = round(max(o, c) * (1 + random.uniform(0.0005, 0.0018)), 2)
        l = round(min(o, c) * (1 - random.uniform(0.0005, 0.0018)), 2)
        p = c
        candles.append({"time": t, "open": o, "high": h, "low": l, "close": c})
        volumes.append({"time": t, "value": random.randint(10000, 90000), "color": "rgba(16,185,129,0.45)" if c >= o else "rgba(239,68,68,0.45)"})
    return jsonify({"ok": True, "symbol": sym, "candles": candles, "volumes": volumes})


@app.route("/api/auth/state", methods=["GET"])
def api_auth_state():
    auth = db_get("auth", {"registered": False})
    tg_ready = bool(os.environ.get("TELEGRAM_BOT_TOKEN") and os.environ.get("TELEGRAM_CHAT_ID"))
    return jsonify({"registered": bool(auth.get("registered")), "authenticated": require_auth(), "name": auth.get("name", ""), "telegram_otp": tg_ready})


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    d = request.json or {}
    lid, pin = str(d.get("loginId", "")).strip(), str(d.get("pin", "")).strip()
    if not lid or len(pin) < 4:
        return jsonify({"error": "Enter Mobile/User ID & min 4-digit PIN."}), 400
    db_set("auth", {"registered": True, "name": d.get("name", "Trader") or "Trader", "loginId": lid, "pinHash": hash_pin(pin), "failedAttempts": 0, "lockUntil": 0})
    session.permanent = True
    session["authenticated"] = True
    return jsonify({"status": "OK"})


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    auth = db_get("auth", {"registered": False})
    if not auth.get("registered"):
        return jsonify({"error": "No account registered yet. Tap Register."}), 400
    now = time.time()
    if auth.get("lockUntil", 0) > now:
        return jsonify({"error": f"Locked for {int(auth['lockUntil'] - now)}s."}), 403
    d = request.json or {}
    if str(d.get("loginId", "")).strip().lower() == str(auth.get("loginId", "")).lower() and hash_pin(d.get("pin", "")) == auth.get("pinHash"):
        auth["failedAttempts"], auth["lockUntil"] = 0, 0
        db_set("auth", auth)
        session.permanent = True
        session["authenticated"] = True
        return jsonify({"status": "OK"})
    auth["failedAttempts"] = auth.get("failedAttempts", 0) + 1
    if auth["failedAttempts"] >= 5:
        auth["lockUntil"] = now + 60
    db_set("auth", auth)
    return jsonify({"error": f"Invalid ID or PIN ({auth['failedAttempts']}/5)."}), 401


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"status": "OK"})


@app.route("/api/status", methods=["GET"])
@fast_api_response(ttl_seconds=1.0)
def api_status():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    with state_lock:
        if time.time() - runtime.get("last_tick_ts", 0.0) >= 1.2:
            try:
                step_engine_locked()
            except Exception as e:
                print(f"Watchdog tick error: {e}")

        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        closed_all = db_get("closed_trades", [])
        safe_brokers = [
            {
                "id": b["id"], "broker_type": b.get("broker_type", "CUSTOM"),
                "broker_name": b.get("broker_name", "Broker"), "account_label": b.get("account_label", ""),
                "client_id": b.get("client_id", ""), "trade_permission": b.get("trade_permission", False),
                "verified": b.get("verified", False)
            }
            for b in brokers
        ]
        eff_sl, eff_tgt, eff_tsl = get_effective_risk(s)
        return jsonify({
            "auto_armed": runtime["auto_armed"], "running": runtime["running"], "status_text": runtime["status_text"],
            "server_time": now_ist().strftime("%H:%M:%S"), "realized_pnl": runtime["realized_pnl"],
            "unrealized_pnl": runtime["unrealized_pnl"], "total_pnl": round(runtime["realized_pnl"] + runtime["unrealized_pnl"], 2),
            "open_positions": runtime["open_positions"],
            "recent_closed": closed_all[:8],
            "closed_trades": closed_all[:30],
            "logs": runtime["logs"][:40], "ticks": runtime["ticks"], "market_intel": runtime["market_intel"],
            "effective_risk": {"sl": eff_sl, "tgt": eff_tgt, "tsl": eff_tsl},
            "settings": s, "brokers": safe_brokers
        })


@app.route("/api/manual/order", methods=["POST"])
def api_manual_order():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    d = request.json or {}
    inst = str(d.get("instrument", "NIFTY")).strip().upper()
    opt_type = str(d.get("side", "CE")).strip().upper()
    qty = max(1, int(d.get("qty", 75) or 75))

    with state_lock:
        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        mode = s.get("mode", "PAPER")

        if inst in runtime["ticks"] and runtime["ticks"][inst] > 0:
            spot = runtime["ticks"][inst]
            step = 100.0 if inst in ("BANKNIFTY", "SENSEX") else 50.0
            strike = int(round(spot / step) * step)
            symbol = f"{inst} {strike} {opt_type}"
        else:
            symbol = f"{inst} {opt_type}"

        cap = max(1000.0, float(s.get("daily_capital", 5000.0)))
        entry = max(25.0, min(220.0, round((cap * 0.35) / max(1, qty), 2)))
        eff_sl, eff_tgt, _ = get_effective_risk(s)
        sl = round(entry * (1.0 - eff_sl / 100.0), 2)
        tgt = round(entry * (1.0 + eff_tgt / 100.0), 2)
        acc_tag = dispatch_order(mode, brokers, symbol, "BUY", qty, entry)
        if not acc_tag:
            return jsonify({"error": "No Demat account permitted for LIVE trade."}), 400

        runtime["open_positions"].insert(0, {
            "id": f"MAN{int(time.time()*1000)}",
            "strategy": "Manual Study Order", "broker": acc_tag, "symbol": symbol,
            "qty": qty, "entry_price": entry, "ltp": entry,
            "high_ltp": entry, "sl_price": sl, "target_price": tgt, "pnl": 0.0
        })
        persist_engine_state_locked()
        add_log(f"MANUAL BUY [{acc_tag}] {symbol} x{qty} @ Rs.{entry} | SL: Rs.{sl}", "SUCCESS")
        return jsonify({"status": "OK", "symbol": symbol, "entry": entry})


@app.route("/api/engine/auto-mode", methods=["POST"])
def api_auto_mode():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    enable = bool((request.json or {}).get("enable"))
    with state_lock:
        runtime["auto_armed"] = enable
        if not enable:
            runtime["running"] = False
            runtime["status_text"] = "STOPPED"
        persist_engine_state_locked()
        add_log("AUTO-MODE ARMED (ON)." if enable else "AUTO-MODE STOPPED.", "SUCCESS" if enable else "WARN")
        return jsonify({"auto_armed": runtime["auto_armed"]})


@app.route("/api/engine/panic-exit", methods=["POST"])
def api_panic_exit():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    with state_lock:
        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        close_all_locked(s.get("mode", "PAPER"), brokers, "EMERGENCY EXIT ALL")
        runtime["auto_armed"], runtime["running"], runtime["status_text"] = False, False, "STOPPED"
        persist_engine_state_locked()
        add_log("EMERGENCY EXIT ALL executed!", "ERROR")
        return jsonify({"status": "OK"})


@app.route("/api/engine/exit-pos", methods=["POST"])
def api_exit_pos():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    pid = (request.json or {}).get("id")
    with state_lock:
        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        closed = db_get("closed_trades", [])
        rem = []
        for p in runtime["open_positions"]:
            if p["id"] == pid:
                dispatch_order(s.get("mode", "PAPER"), brokers, p["symbol"], "SELL", p["qty"], p["ltp"])
                p["exit_price"], p["exit_time"], p["exit_reason"] = p["ltp"], now_ist().strftime("%H:%M:%S"), "MANUAL EXIT"
                runtime["realized_pnl"] = round(runtime["realized_pnl"] + float(p["pnl"]), 2)
                closed.insert(0, p)
                add_log(f"MANUAL EXIT {p['symbol']} @ Rs.{p['ltp']} | Study P&L: Rs.{p['pnl']}", "SUCCESS" if p["pnl"] >= 0 else "WARN")
            else:
                rem.append(p)
        runtime["open_positions"] = rem
        runtime["unrealized_pnl"] = round(sum(float(x.get("pnl", 0.0)) for x in rem), 2)
        db_set("closed_trades", closed[:100])
        persist_engine_state_locked()
        return jsonify({"status": "OK"})


@app.route("/api/engine/reset", methods=["POST"])
def api_reset():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    with state_lock:
        runtime["realized_pnl"], runtime["unrealized_pnl"] = 0.0, 0.0
        runtime["open_positions"] = []
        if not runtime["auto_armed"]:
            runtime["status_text"] = "STOPPED"
        db_set("closed_trades", [])
        persist_engine_state_locked()
        add_log("Day reset: P&L, open & closed trade list cleared.", "INFO")
        return jsonify({"status": "OK"})


@app.route("/api/settings", methods=["POST"])
def api_settings():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    s = db_get("settings", DEFAULT_SETTINGS)
    s.update(request.json or {})
    db_set("settings", s)
    return jsonify({"status": "OK"})


@app.route("/api/brokers", methods=["POST", "DELETE"])
def api_brokers():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    brokers = db_get("brokers", DEFAULT_BROKERS)
    if request.method == "POST":
        d = request.json or {}
        if d.get("action") == "TOGGLE":
            for b in brokers:
                if b["id"] == d.get("id"):
                    b["trade_permission"] = not b.get("trade_permission", False)
            db_set("brokers", brokers)
            return jsonify({"status": "OK"})
        brokers.append({
            "id": f"BRK{int(time.time()*1000)}",
            "broker_type": d.get("broker_type", "ANGEL_ONE"),
            "broker_name": d.get("broker_name", "Angel One (SmartAPI)"),
            "account_label": d.get("account_label", "My Demat"),
            "client_id": d.get("client_id", ""),
            "api_key": d.get("api_key", ""),
            "api_secret": d.get("api_secret", ""),
            "access_token": d.get("access_token", ""),
            "mpin": d.get("mpin", ""),
            "totp_secret": d.get("totp_secret", ""),
            "webhook_url": d.get("webhook_url", ""),
            "trade_permission": True,
            "verified": False
        })
        db_set("brokers", brokers)
        return jsonify({"status": "ADDED"})
    bid = request.args.get("id")
    brokers = [b for b in brokers if b["id"] != bid]
    db_set("brokers", brokers)
    return jsonify({"status": "DELETED"})


@app.route("/api/auth/change-pin", methods=["POST"])
def api_change_pin():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    d = request.json or {}
    old_pin, new_pin = str(d.get("old_pin", "")).strip(), str(d.get("new_pin", "")).strip()
    if len(new_pin) < 4:
        return jsonify({"error": "Naya PIN kam se kam 4 digit ka hona chahiye."}), 400
    auth = db_get("auth", {})
    if hash_pin(old_pin) != auth.get("pinHash"):
        return jsonify({"error": "Purana PIN galat hai."}), 401
    auth["pinHash"] = hash_pin(new_pin)
    db_set("auth", auth)
    return jsonify({"status": "OK", "msg": "PIN safaltapoorvak badal gaya!"})


@app.route("/api/agent/signal", methods=["GET"])
def api_agent_signal():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    with state_lock:
        vix = runtime["market_intel"].get("india_vix") or 14.0
        sig = VajraMultiRoleAgent.fast_market_signal(runtime["ticks"], runtime.get("tick_changes", {}), vix)
        return jsonify({"ok": True, "signal": sig})


@app.route("/api/agent/audit", methods=["POST"])
def api_agent_audit():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    enabled = bool((request.json or {}).get("gemini_connected", False))
    provider = str((request.json or {}).get("provider", "gemini_ai")).strip()
    with state_lock:
        err_cnt = sum(1 for l in runtime["logs"] if l.get("level") == "ERROR")
        warn_cnt = sum(1 for l in runtime["logs"] if l.get("level") == "WARN")
        vix = runtime["market_intel"].get("india_vix") or 14.0
        meta = {
            "app_version": "v2.8.0",
            "error_count": err_cnt,
            "warn_count": warn_cnt,
            "db_backend": "Firebase" if fs_db else "SQLite",
            "keep_alive_active": True,
            "auto_armed": runtime["auto_armed"],
            "vix_level": "HIGH" if vix >= 18 else "NORMAL"
        }
    res = VajraMultiRoleAgent.run_cloud_audit(enabled, provider, meta)
    return jsonify(res)


@app.route("/api/agent/autocommit", methods=["POST"])
def api_agent_autocommit():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    data = request.json or {}
    file_path = str(data.get("file_path", "")).strip()
    new_code = str(data.get("new_code", ""))
    commit_msg = str(data.get("commit_msg", "AI Agent Auto-Fix")).strip()
    if not file_path or not new_code:
        return jsonify({"ok": False, "msg": "file_path aur new_code zaroori hai."}), 400
    res = VajraMultiRoleAgent.auto_commit_to_github(file_path, new_code, commit_msg)
    return jsonify(res)


@app.route("/api/brokers/test", methods=["POST"])
def api_test_broker():
    if not require_auth():
        return jsonify({"error": "Unauthorized"}), 401
    bid = (request.json or {}).get("id")
    brokers = db_get("brokers", DEFAULT_BROKERS)
    for b in brokers:
        if b["id"] == bid:
            res = UniversalBrokerEngine.test_connection(b)
            b["verified"] = bool(res.get("ok"))
            if res.get("session_token"):
                b["session_token"] = res["session_token"]
            db_set("brokers", brokers)
            with state_lock:
                add_log(f"Demat Login Test [{b['broker_name']}]: {res.get('msg')}", "SUCCESS" if res.get("ok") else "ERROR")
            return jsonify(res)
    return jsonify({"ok": False, "msg": "Broker not found."}), 404


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8000)), debug=False)