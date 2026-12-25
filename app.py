import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import wraps
import gzip
import hashlib
import hmac
import inspect
import json
import os
import re
import secrets
import sqlite3
import threading
import time
import xml.etree.ElementTree as ET
from flask import Flask, jsonify, make_response, render_template, request, session
import requests
from werkzeug.security import check_password_hash, generate_password_hash
from ai_agent import VajraMultiRoleAgent
from broker_engine import UniversalBrokerEngine, tick_round, TICK
try:
    from broker_engine import KotakFeed
except ImportError:  # purana broker_engine.py — live feed ke bina bhi app chale
    KotakFeed = None

try:
    import firebase_admin
    from firebase_admin import credentials, firestore
except ImportError:
    firebase_admin = None

try:
    from cryptography.fernet import Fernet, InvalidToken
except ImportError:
    Fernet = None
    InvalidToken = Exception

APP_VERSION = "v4.5.9"
APP_START_TS = time.time()
BOOT_GRACE = 90   # 🔄 restart ke baad itne sec nayi Auto entry nahi
IST = timezone(timedelta(hours=5, minutes=30))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("DB_PATH", os.path.join(BASE_DIR, "vajratrade_universal.db"))

app = Flask(__name__)

fs_db = None
_mem_cache = {}


class _TimedLock:
    """Saadharan Lock jaisa hi — bas yaad rakhta hai kisne kab pakda. 🔒 Watchdog isse batata hai ki kaunsi line 20s+ atki
    (22 Dec: v4.1.9 server 1 ghanta atka raha, log me ek line nahi thi — ab aisa chhupa nahi rahega)."""

    def __init__(self, name):
        self._l, self.name, self.owner, self.since, self.dumped = threading.Lock(), name, None, 0.0, False

    def acquire(self, blocking=True, timeout=-1):
        ok = self._l.acquire(blocking, timeout)
        if ok:
            self.owner, self.since, self.dumped = threading.get_ident(), time.time(), False
        return ok

    def release(self):
        self.owner = None
        self._l.release()

    def locked(self):
        return self._l.locked()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *a):
        self.release()


_db_lock = _TimedLock("db")
FS_TIMEOUT = 8          # Firebase ka har kaam max itne second (pehle koi seema nahi thi — atak jaye to poora app atakta)
_FS_PENDING = {}        # key -> raw: Firebase me likhna baaki (peeche wala writer likhta hai; engine intezaar nahi karta)
_FS_EVT = threading.Event()
_otp_store = {"code": None, "expires": 0, "attempts": 0, "last_sent": 0}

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


# ---------------------------------------------------------------- DATABASE
def init_db():
    conn = sqlite3.connect(DB_PATH, timeout=5)
    conn.execute("CREATE TABLE IF NOT EXISTS kv_store (k TEXT PRIMARY KEY, v TEXT)")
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
        # 🔓 Firebase lock ke BAHAR aur samay-seema ke saath — Firebase atke to bhi baaki app nahi atakta
        try:
            doc = fs_db.collection("vajratrade_store").document(key).get(timeout=FS_TIMEOUT)
            raw = doc.to_dict().get("v") if doc.exists else None
            with _db_lock:
                if key in _mem_cache:          # beech me kisi ne naya likh diya — wahi sahi
                    raw = _mem_cache[key]
                elif raw is not None:
                    _mem_cache[key] = raw
            if raw is not None:
                return json.loads(raw)
            return default
        except Exception as e:
            print(f"Firestore read error ({key}): {e}", flush=True)
    with _db_lock:
        conn = sqlite3.connect(DB_PATH, timeout=5)
        row = conn.execute("SELECT v FROM kv_store WHERE k = ?", (key,)).fetchone()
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
            _FS_PENDING[key] = raw      # Firebase me peeche se likha jayega (engine/request intezaar nahi karte)
        conn = sqlite3.connect(DB_PATH, timeout=5)
        conn.execute("REPLACE INTO kv_store (k, v) VALUES (?, ?)", (key, raw))
        conn.commit()
        conn.close()
    if fs_db is not None:
        _FS_EVT.set()


def _fs_flush(max_wait=None):
    """Baaki Firebase writes likho (har ek samay-seema ke saath). Fail ho to wapas line me — agli baar phir."""
    t0 = time.time()
    while True:
        with _db_lock:
            if not _FS_PENDING:
                return True
            key = next(iter(_FS_PENDING))
            raw = _FS_PENDING.pop(key)
        try:
            fs_db.collection("vajratrade_store").document(key).set({"v": raw}, timeout=FS_TIMEOUT)
        except Exception as e:
            print(f"Firestore write error ({key}): {e}", flush=True)
            with _db_lock:
                _FS_PENDING.setdefault(key, raw)   # naya value aa chuka ho to wahi rahe
            return False
        if max_wait is not None and time.time() - t0 > max_wait:
            return False


def fs_writer_loop():
    """🗄️ Firebase writer: lock pakde bina, ek-ek karke likhta hai. Fail par 5s baad phir."""
    while True:
        _FS_EVT.wait(5)
        _FS_EVT.clear()
        if fs_db is not None and _FS_PENDING:
            if not _fs_flush():
                time.sleep(5)


if fs_db is not None:
    threading.Thread(target=fs_writer_loop, daemon=True, name="vt-fswriter").start()
    import atexit
    atexit.register(lambda: _fs_flush(max_wait=8))   # band hote waqt baaki data likh do (deploy/restart)


init_db()

# ---------------------------------------------------------------- SECRET KEY & SESSION
_secret = os.environ.get("SECRET_KEY", "").strip()
if not _secret or _secret == "vajratrade_ai_universal_secret_2026":
    _secret = db_get("_app_secret", None)
    if not _secret:
        _secret = secrets.token_hex(32)
        db_set("_app_secret", _secret)
app.secret_key = _secret
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.environ.get("COOKIE_SECURE", "1") != "0",
    PERMANENT_SESSION_LIFETIME=timedelta(hours=24),
    MAX_CONTENT_LENGTH=600 * 1024,
)

# ---------------------------------------------------------------- PIN HASHING
_LEGACY_SALT = "VT_UNI_SALT_99_"


def hash_pin(pin: str) -> str:
    return generate_password_hash(str(pin), method="pbkdf2:sha256:600000", salt_length=16)


def verify_pin(pin: str, stored: str) -> bool:
    if not stored:
        return False
    if stored.startswith(("pbkdf2:", "scrypt:")):
        try:
            return check_password_hash(stored, str(pin))
        except Exception:
            return False
    legacy = hashlib.sha256((_LEGACY_SALT + str(pin)).encode("utf-8")).hexdigest()
    return hmac.compare_digest(legacy, stored)


def needs_rehash(stored: str) -> bool:
    return not str(stored or "").startswith(("pbkdf2:", "scrypt:"))


# ---------------------------------------------------------------- BROKER KEY ENCRYPTION
SECRET_FIELDS = ("api_key", "api_secret", "access_token", "mpin", "totp_secret", "session_token", "webhook_url")
_ENC_PREFIX = "enc1:"


def _make_fernet():
    if Fernet is None:
        return None
    raw = os.environ.get("BROKER_ENC_KEY", "").strip() or app.secret_key
    key = base64.urlsafe_b64encode(hashlib.sha256(("VT_BRK_" + raw).encode()).digest())
    return Fernet(key)


_fernet = _make_fernet()


def enc_val(v):
    v = "" if v is None else str(v)
    if not v or v.startswith(_ENC_PREFIX) or _fernet is None:
        return v
    return _ENC_PREFIX + _fernet.encrypt(v.encode()).decode()


def dec_val(v):
    v = "" if v is None else str(v)
    if not v.startswith(_ENC_PREFIX):
        return v
    if _fernet is None:
        return ""
    try:
        return _fernet.decrypt(v[len(_ENC_PREFIX):].encode()).decode()
    except InvalidToken:
        return ""


def encrypt_broker(b):
    out = dict(b)
    for f in SECRET_FIELDS:
        if f in out:
            out[f] = enc_val(out[f])
    return out


def decrypt_broker(b):
    out = dict(b)
    for f in SECRET_FIELDS:
        if f in out:
            out[f] = dec_val(out[f])
    return out


def mask_client_id(cid):
    parts = [p.strip() for p in str(cid or "").split(",")]
    masked = []
    for p in parts:
        masked.append(p if len(p) <= 4 else ("•" * (len(p) - 4)) + p[-4:])
    return ",".join(masked)


def public_broker(b):
    return {
        "id": b.get("id"),
        "broker_type": b.get("broker_type", "CUSTOM"),
        "broker_name": b.get("broker_name", "Broker"),
        "account_label": b.get("account_label", ""),
        "client_id": mask_client_id(b.get("client_id", "")),
        "trade_permission": bool(b.get("trade_permission", False)),
        "verified": bool(b.get("verified", False)),
    }


# ---------------------------------------------------------------- DEFAULTS
DEFAULT_SETTINGS = {
    "mode": "PAPER",
    "analyst_mode": True,
    "ai_auditor_on": False,
    "news_guard": True,
    "ai_dynamic_risk": True,
    "market_open": "09:15",
    "market_close": "15:15",
    "daily_capital": 5000.0,
    "live_cap_limit": 0.0,
    "live_cap_auto": True,
    "pyramid_on": True,
    "smart_exit_on": True,
    "daily_profit_target": 1500.0,
    "daily_max_loss": 500.0,
    "stop_loss_pct": 6.0,
    "target_pct": 18.0,
    "trailing_sl_pct": 3.0,
    "breakeven_lock": True,
    "max_open_positions": 2,
    "max_spread_pct": 3.0,
    "cool_losses": 2,
    "cool_minutes": 45,
    "reentry_gap_min": 5,
    "strategy_mode": "ANALYST",
    "bt_agent_on": True,
    "risk_agent_on": True,
    "budget_strike": True,
    "master_auto_on": True,
    "master_auto_apply": False,
    "brokerage_mis": 0.0,
    "brokerage_nrml": 20.0,
    "vix_spike_pct": 4.0,
    "straddle_decay_pct": 15.0,
    "expiry_cutoff": "14:00",
    "last_entry": "14:45",
    "first_entry": "09:45",       # 🕘 isse pehle Auto entry nahi (shuru ki uthal-puthal)
    "max_trades_day": 6,          # 🔢 din me max kitne Auto trade (kharcha + zyada trading rokna; Pyramid / Manual alag)
    "max_lots_auto": 5,           # 🎯 ek Auto trade me max kitne lot (capital + risk-seema me jitne fit, jisme munafa sabse zyada)
    "min_conf": 50,               # 🎚️ Analyst ka trade tabhi jab bharosa itna % ya zyada (23 Dec: 32% par BANKNIFTY CALL −₹612)
    "recovery_conf": 75,          # ⏳ exit ke baad gap ke beech bhi trade — sirf itne % ya zyada bharose par
    "min_conf_auto": True,        # 🎚️ AUTO = 40-49% bharosa par bhi trade, agar bazaar saath ho (index EMA + NIFTY EMA + din ki chaal me 2 sahi)
    "fast_cut_auto": True,        # ⚡ AUTO = turant-kaatna % / second bazaar ke haal + option bhav ke hisaab se
    "fast_cut_pct": 1.0,          # ⚡ MANUAL: option itna % gire (apne low par) to turant bahar
    "fast_cut_sec": 10,           # ⚡ MANUAL: entry ke itne second baad se
    "trend_day_on": True,         # 📏➡️ din ki chaal-rok ke baad bhi TREND ki disha me mazboot trade (Analyst 75%+, EMA saath, din 0.6%+) — aadhe risk par; ulti disha band
    "tg_alerts_on": True,         # 📨 har trade ki entry/exit Telegram par (Render par TELEGRAM_BOT_TOKEN + TELEGRAM_CHAT_ID chahiye)
    "day_loss_cap_on": True,      # 🛡️ AUTO = din ki Max Loss capital ke "day_loss_cap_pct"% se zyada nahi (aapki likhi seema upar ki had)
    "day_loss_cap_pct": 8.0,      # 🛡️ capital ka kitna % = din ka sabse bada nuksaan
    "early_entry_auto": True,     # ⚡ jaldi-entry samay se pehli entry tak sirf mazboot + saaf disha wala trade (aadhe risk par)
    "early_from": "09:16",        # ⚡ jaldi entry kab se (9:15 ka pehla minute: option ka bhav/spread sabse kachcha)
    "smart_target_on": True,      # 🚀 target par chaal jaari → target aage (70% pakka); chaal khatam → book. Palatne ke sanket → chhota munafa bhi book. Laut raha bazaar → jaldi-exit ruke
    "loss_cut_on": True,          # 🧯 bazaar khilaaf + nuksaan badh raha → SL ka intezaar nahi, chhote nuksaan par bahar (recovery ke liye seema bache)
    "best_pick_auto": True,       # 🎯 saare index × strike (ITM/ATM/OTM) me sabse zyada andazan munafa wala trade; munafe me chal rahe index me doosra strike bhi
    "trade_risk_pct": 50.0,       # 🛡️ 1 trade ka SL nuksaan din ki Max Loss ke kitne % tak
    "profit_guard_on": True,      # 💰 Munafa bachao: Paltav-Exit + din ka munafa guard
    "day_giveback_pct": 40.0,     # 💰 aaj BOOK hua munafa apne top se kitna % ghate to nayi Auto entry band (khule trade apne niyam se)
    "data_agent_on": True,        # 📊 Data Agent: apne trade data se ghaate wale index roko
    "trend_guard_on": True,       # 📉 Trend ke khilaaf trade nahi (girte din CALL / chadhte din PUT nahi)
    "range_exhaust_pct": 85,
    "max_slip_pct": 3.0,
}

DEFAULT_BROKERS = []
# NSE ne Dec 30, 2025 se lot badle: NIFTY 65, BANKNIFTY 30, FINNIFTY 60 (SENSEX 20). LIVE me Kotak ka asli lot hi lagta hai.
LOT_MAP = {"NIFTY": 65, "BANKNIFTY": 30, "FINNIFTY": 60, "SENSEX": 20}
STEP_MAP = {"NIFTY": 50, "BANKNIFTY": 100, "FINNIFTY": 50, "SENSEX": 100}

ENV_USER = os.environ.get("VAJRA_LOGIN_ID", "").strip()
ENV_PIN = os.environ.get("VAJRA_LOGIN_PIN", "").strip()
if ENV_USER and ENV_PIN and not db_get("auth", {}).get("registered"):
    db_set("auth", {
        "registered": True,
        "name": os.environ.get("VAJRA_USER_NAME", "Trader"),
        "loginId": ENV_USER,
        "pinHash": hash_pin(ENV_PIN),
        "failedAttempts": 0,
        "lockUntil": 0,
    })

if db_get("settings", None) is None:
    db_set("settings", DEFAULT_SETTINGS)
if db_get("brokers", None) is None:
    db_set("brokers", DEFAULT_BROKERS)

_brk = db_get("brokers", [])
_brk_enc = [encrypt_broker(b) for b in _brk]
if _brk_enc != _brk:
    db_set("brokers", _brk_enc)

saved_engine = db_get("engine_state", {})

state_lock = _TimedLock("engine")
runtime = {
    "profit_lock": None,   # 🚀 Profit Run: target ke baad bacha hua pakka munafa (None = run chalu nahi)
    "profit_peak": 0.0,
    "day_lock": saved_engine.get("day_lock") if isinstance(saved_engine.get("day_lock"), dict) else {},
    "day_peak": float(saved_engine.get("day_peak") or 0.0) if saved_engine.get("trade_date") == now_ist().strftime("%Y-%m-%d") else 0.0,
    "guard_stop": saved_engine.get("guard_stop") if saved_engine.get("trade_date") == now_ist().strftime("%Y-%m-%d") else None,
    "ml_floor": saved_engine.get("ml_floor") if saved_engine.get("trade_date") == now_ist().strftime("%Y-%m-%d") else None,
    "auto_armed": bool(saved_engine.get("auto_armed", False)),
    # 🔄 update/restart ke baad bhi cooling-off, gap aur lagatar-nuksaan ginti yaad rahe (pehle restart par mit jaati thi)
    "cool_until": float(saved_engine.get("cool_until") or 0.0),
    "last_exit_ts": float(saved_engine.get("last_exit_ts") or 0.0),
    "sl_streak": int(saved_engine.get("sl_streak") or 0) if saved_engine.get("trade_date") == now_ist().strftime("%Y-%m-%d") else 0,
    "running": False,
    "status_text": saved_engine.get("status_text", "STOPPED"),
    "trade_date": saved_engine.get("trade_date", now_ist().strftime("%Y-%m-%d")),
    "realized_pnl": round(float(saved_engine.get("realized_pnl", 0.0)), 2),
    "unrealized_pnl": 0.0,
    "open_positions": saved_engine.get("open_positions", []) if isinstance(saved_engine.get("open_positions"), list) else [],
    "tick_counter": 0,
    "last_tick_ts": 0.0,
    "last_entry_ts": 0.0,
    "last_persist_ts": 0.0,
    "last_market_fetch_ts": 0.0,
    "market_source": "INIT",
    "logs": [{"time": now_ist().strftime("%H:%M:%S"), "level": "INFO", "msg": f"VajraTrade Pro AI {APP_VERSION} Ready ({'Firebase DB' if fs_db else 'Local DB'})."}],
    "ticks": {},          # asli feed aane tak khaali ("--") — pehle yahan purane likhe hue bhav the (nakli)
    "prev_ticks": {},
    "tick_changes": {"NIFTY": 0.0, "BANKNIFTY": 0.0, "FINNIFTY": 0.0, "SENSEX": 0.0},
    "prev_close": {},   # 📅 pichhle karobari din ka close — screen par "ank + %" isi se (Kotak jaisa)
    "market_intel": {
        "gift_nifty": "--",
        "us_nasdaq": "--",
        "india_vix": None,    # asli VIX aane tak khaali (pehle 14 likha tha — nakli)
        "crude_oil": "--",
        "usd_inr": "--",
        "sentiment": "NEUTRAL",
        "ai_score": 50,
        "ai_note": "Market data sync ho raha hai...",
        "headline": "Market data syncing with live feeds...",
        "news_list": [],
        "last_updated": "--:--",
    },
}

if runtime["open_positions"]:
    runtime["unrealized_pnl"] = round(sum(float(p.get("pnl", 0.0)) for p in runtime["open_positions"]), 2)


def persist_engine_state_locked(force=True):
    now = time.time()
    if not force and now - runtime.get("last_persist_ts", 0.0) < 5.0:
        return
    runtime["last_persist_ts"] = now
    db_set("engine_state", {
        "auto_armed": runtime["auto_armed"],
        "status_text": runtime["status_text"],
        "trade_date": runtime["trade_date"],
        "realized_pnl": runtime["realized_pnl"],
        "open_positions": runtime["open_positions"][:10],
        "day_lock": runtime.get("day_lock") or {},
        "day_peak": runtime.get("day_peak", 0.0),
        "guard_stop": runtime.get("guard_stop"),
        "ml_floor": runtime.get("ml_floor"),
        "cool_until": runtime.get("cool_until", 0.0),
        "last_exit_ts": runtime.get("last_exit_ts", 0.0),
        "sl_streak": runtime.get("sl_streak", 0),
        "saved_at": now_ist().strftime("%H:%M:%S"),
    })


def add_log(msg, level="INFO"):
    runtime["logs"].insert(0, {"time": now_ist().strftime("%H:%M:%S"), "level": level, "msg": str(msg)[:300]})
    runtime["logs"] = runtime["logs"][:80]


# ---------------------------------------------------------------- MARKET DATA (FAST, PARALLEL)
BULL_WORDS = ("rally", "surge", "gain", "high", "bull", "jump", "fii buy", "rate cut", "growth", "strong", "positive")
BEAR_WORDS = ("crash", "fall", "drop", "plunge", "bear", "war", "inflation", "fii sell", "rate hike", "weak", "slump", "tariff")

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "application/json,text/plain,*/*",
}
_http = requests.Session()
_http.headers.update(HTTP_HEADERS)
_pool = ThreadPoolExecutor(max_workers=8)
_slow_pool = ThreadPoolExecutor(max_workers=3)
FEED_DIAG = {"yahoo": "--", "nse": "--", "yahoo_block_until": 0.0, "stage": "start", "beat": 0.0, "restarts": 0}
FEED_GEN = {"n": 0}
_feed_times = {"extras": 0.0, "news": 0.0}

INDEX_YAHOO = {"NIFTY": "^NSEI", "BANKNIFTY": "^NSEBANK", "FINNIFTY": "NIFTY_FIN_SERVICE.NS", "SENSEX": "^BSESN"}
EXTRA_YAHOO = {"VIX": "^INDIAVIX", "NAS": "^IXIC", "CRUDE": "CL=F", "USDINR": "INR=X", "NIKKEI": "^N225", "HANGSENG": "^HSI"}


def map_yahoo_symbol(sym):
    u = str(sym).upper().strip()
    if u in INDEX_YAHOO:
        return INDEX_YAHOO[u]
    if not re.fullmatch(r"[A-Z0-9^._=\-&]{1,30}", u):
        return "^NSEI"
    if u.endswith(".NS") or u.endswith(".BO") or u.startswith("^"):
        return u
    return u + ".NS"


YAHOO_PREV = {}   # yahoo symbol -> pichhle din ka close


def _yahoo_close_after_hours(res):
    """Bazaar band hone ke 10 min baad: aaj ki din-candle ka close = exchange ka ASLI close (BSE/NSE aakhri 30 min ka ausat).
    Yahoo ka regularMarketPrice aakhri tick hota hai — 24 Dec SENSEX: tick 82141.19, asli close 82179.20 (Kotak ₹38 alag dikh raha tha)."""
    try:
        meta = res.get("meta") or {}
        rmt, off = meta.get("regularMarketTime"), int(meta.get("gmtoffset") or 0)
        if not rmt or time.time() - float(rmt) < 600:
            return None
        ts = res.get("timestamp") or []
        cl = (((res.get("indicators") or {}).get("quote") or [{}])[0] or {}).get("close") or []
        if ts and cl and cl[-1] and (int(ts[-1]) + off) // 86400 == (int(rmt) + off) // 86400:
            return float(cl[-1])
    except Exception:
        pass
    return None


def _yahoo_prev_close(res):
    """📅 Pichhle KAROBARI DIN ka close. ⚠️ range=5d me Yahoo ka "chartPreviousClose" 5 din PEHLE ka close hota hai
    (24 Dec: NIFTY asli -0.34% tha, app -1.3% dikha raha tha — Trend guard, din ki chaal, Asia, Heavyweights sab galat).
    Isliye roz ki candles me se aaj (bazaar ki taareekh) se pehle wali aakhri candle ka close lo."""
    meta = res.get("meta") or {}
    off = int(meta.get("gmtoffset") or 0)
    rmt = meta.get("regularMarketTime")
    ts = res.get("timestamp") or []
    closes = (((res.get("indicators") or {}).get("quote") or [{}])[0] or {}).get("close") or []
    prev = None
    if rmt:
        mday = (int(rmt) + off) // 86400
        for t, c in zip(ts, closes):
            if c and t and (int(t) + off) // 86400 < mday:
                prev = float(c)
    if not prev:
        pc = meta.get("previousClose") or meta.get("regularMarketPreviousClose")   # (range=1d me hi milta) — chartPreviousClose kabhi nahi
        prev = float(pc) if pc else None
    return prev if prev and prev > 0 else None


def fetch_yahoo_quote(symbol):
    if time.time() < FEED_DIAG["yahoo_block_until"]:
        return None, None
    encoded = requests.utils.quote(symbol, safe="")
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        try:
            r = _http.get(f"https://{host}/v8/finance/chart/{encoded}?interval=1d&range=5d", timeout=(3, 4))
            if r.status_code == 200:
                res = r.json()["chart"]["result"][0]
                meta = res["meta"]
                price = _yahoo_close_after_hours(res) or meta.get("regularMarketPrice")
                if price and float(price) > 0:
                    FEED_DIAG["yahoo"] = "OK"
                    prev = _yahoo_prev_close(res)
                    if prev:
                        YAHOO_PREV[symbol] = round(prev, 2)
                    chg_pct = round(((float(price) - prev) / prev) * 100.0, 2) if prev else None
                    return round(float(price), 2), chg_pct
            else:
                FEED_DIAG["yahoo"] = f"HTTP {r.status_code}"
                if r.status_code == 429:
                    FEED_DIAG["yahoo_block_until"] = time.time() + 120
                    return None, None
        except Exception as e:
            FEED_DIAG["yahoo"] = type(e).__name__
            continue
    return None, None


def fast_quotes(sym_map):
    futures = {name: _pool.submit(fetch_yahoo_quote, ysym) for name, ysym in sym_map.items()}
    out, deadline = {}, time.time() + 12
    for name, fut in futures.items():
        try:
            p, c = fut.result(timeout=max(0.1, deadline - time.time()))
            if p:
                out[name] = (p, c)
        except Exception:
            pass
    return out


_pending = {}


def _with_deadline(fn, seconds, label):
    old = _pending.get(label)
    if old is not None and not old.done():
        FEED_DIAG[label] = "STILL STUCK"
        return None
    fut = _slow_pool.submit(fn)
    _pending[label] = fut
    try:
        return fut.result(timeout=seconds)
    except Exception:
        FEED_DIAG[label] = "TIMEOUT"
        return None


def fetch_nse_indices():
    out = {}
    try:
        s = requests.Session()
        s.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=4)
        r = s.get("https://www.nseindia.com/api/allIndices", headers=HTTP_HEADERS, timeout=5)
        if r.status_code == 200:
            names = {
                "NIFTY 50": "NIFTY",
                "NIFTY BANK": "BANKNIFTY",
                "NIFTY FINANCIAL SERVICES": "FINNIFTY",
                "INDIA VIX": "VIX",
            }
            for item in r.json().get("data", []):
                k = names.get(item.get("index"))
                if k and item.get("last"):
                    out[k] = (round(float(item["last"]), 2), round(float(item.get("percentChange") or 0), 2))
    except Exception:
        pass
    return out


# ---- GIFT NIFTY (NSE IX) — asli live bhav, sirf dikhane ke liye (trading NSE bhav par hi hoti hai)
GIFT = {"ltp": None, "chg": None, "pct": None, "ts": "--", "at": 0.0, "msg": "abhi tak nahi aaya"}
GIFT_URL = "https://www.nseindia.com/api/NextApi/apiClient?functionName=getGiftNifty"
GIFT_HIST = [tuple(x) for x in (db_get("gift_hist", []) or []) if isinstance(x, (list, tuple)) and len(x) == 2]


def _find_key(obj, key, depth=0):
    if depth > 4:
        return None
    if isinstance(obj, dict):
        if key in obj:
            return obj[key]
        for v in obj.values():
            r = _find_key(v, key, depth + 1)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for v in obj[:5]:
            r = _find_key(v, key, depth + 1)
            if r is not None:
                return r
    return None


def _num(v):
    try:
        return float(str(v).replace(",", "").replace("%", "").strip())
    except (TypeError, ValueError):
        return None


def _gift_nifty_ref():
    """GIFT kis NIFTY bhav se tulna ho (Kotak jaisa): bazaar band = NIFTY ka aakhri close; bazaar chalu = kal ka close.
    (NSE IX ka apna % GIFT ke apne pichhle settlement se hota hai — 25 Dec: NSE IX −0.04%, NIFTY close se +0.30%)"""
    try:
        if is_market_session(db_get("settings", DEFAULT_SETTINGS))[0]:
            return (runtime.get("prev_close") or {}).get("NIFTY")
        return float(runtime["ticks"].get("NIFTY") or 0) or None
    except Exception:
        return None


def fetch_gift_nifty():
    try:
        sess = requests.Session()
        sess.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=4)
        r = sess.get(GIFT_URL, headers=HTTP_HEADERS, timeout=5)
        if r.status_code != 200:
            GIFT["msg"] = f"NSE HTTP {r.status_code}"
            return None
        g = _find_key(r.json(), "giftNifty")
        if isinstance(g, list):
            g = g[0] if g else None
        if not isinstance(g, dict):
            GIFT["msg"] = "GIFT data ka format badal gaya"
            return None
        ltp = _num(g.get("lastprice"))
        if not ltp or ltp <= 0:
            GIFT["msg"] = "GIFT bhav khali aaya"
            return None
        GIFT.update(ltp=round(ltp, 2), chg=_num(g.get("daychange")), pct=_num(g.get("perchange")),
                    ts=str(g.get("timestmp") or "--")[:40], at=time.time(), msg="OK")
        # GIFT ka candle chart koi free source nahi deta — app har minute ka bhav khud jama karke candle banata hai
        if not GIFT_HIST or GIFT_HIST[-1][1] != GIFT["ltp"] or time.time() - GIFT_HIST[-1][0] > 240:
            GIFT_HIST.append((int(time.time()), GIFT["ltp"]))
            del GIFT_HIST[:-3000]
            if time.time() - GIFT.get("saved", 0) > 600:
                GIFT["saved"] = time.time()
                db_set("gift_hist", GIFT_HIST[-3000:])
        return GIFT
    except Exception as e:
        GIFT["msg"] = type(e).__name__
        return None


# Bhav aakhri baar kab hila — isse "ruka/nakli bhav" pakda jata hai (0 = abhi tak hila hi nahi)
PRICE_MOVE = {}
PRICE_SEEN = {}  # feed se aaya aakhri asli bhav (default/startup daam ko "hilna" nahi maana jata)


def price_frozen_secs(k="NIFTY"):
    return time.time() - PRICE_MOVE.get(k, 0.0)


def fetch_live_news():
    items, seen = [], set()
    urls = [
        "https://news.google.com/rss/search?q=NIFTY+OR+Sensex+OR+RBI+stock+market+India&hl=en-IN&gl=IN&ceid=IN:en",
        "https://news.google.com/rss/search?q=US+Fed+OR+Nasdaq+OR+Crude+Oil+global+markets&hl=en-IN&gl=IN&ceid=IN:en",
    ]
    for url in urls:
        try:
            r = _http.get(url, timeout=5)
            if r.status_code == 200:
                root = ET.fromstring(r.content)
                for item in root.findall(".//item")[:5]:
                    t = item.find("title")
                    p = item.find("pubDate")
                    title = t.text if t is not None and t.text else ""
                    if title and title not in seen:
                        seen.add(title)
                        items.append({"title": title[:200], "time": (p.text or "")[:16] if p is not None else ""})
        except Exception:
            pass
    return items[:8]


def sync_market_data_once(include_news=True):
    now = time.time()
    want = dict(INDEX_YAHOO)
    if now - _feed_times["extras"] > 120:
        want.update(EXTRA_YAHOO)
        _feed_times["extras"] = now
    news_fut = None
    if include_news and now - _feed_times["news"] > 300:
        _feed_times["news"] = now
        news_fut = _slow_pool.submit(fetch_live_news)
    FEED_DIAG["stage"] = "yahoo"
    q = fast_quotes(want)

    updated_ticks, updated_chgs = {}, {}
    source_used = "CACHED"
    for n in INDEX_YAHOO:
        if q.get(n):
            updated_ticks[n] = q[n][0]
            if q[n][1] is not None:          # pichhla din ka close na mile to purana % hi rahe (0 ya nakli nahi)
                updated_chgs[n] = q[n][1]
                if YAHOO_PREV.get(INDEX_YAHOO[n]):
                    runtime.setdefault("prev_close", {})[n] = YAHOO_PREV[INDEX_YAHOO[n]]
            source_used = "YAHOO"

    nse_data = {}
    FEED_DIAG["stage"] = "nse"
    if len(updated_ticks) < 3:
        nse_data = _with_deadline(fetch_nse_indices, 12, "nse") or {}
        if nse_data:
            FEED_DIAG["nse"] = "OK"
        elif FEED_DIAG["nse"] != "TIMEOUT":
            FEED_DIAG["nse"] = "NO DATA"
    for k in ("NIFTY", "BANKNIFTY", "FINNIFTY"):
        if k not in updated_ticks and k in nse_data:
            updated_ticks[k], updated_chgs[k] = nse_data[k]
            lp, pc = nse_data[k]
            if lp and pc is not None and pc > -99:
                runtime.setdefault("prev_close", {})[k] = round(lp / (1 + pc / 100.0), 2)
            source_used = "NSE+YAHOO" if source_used == "YAHOO" else "NSE"

    if now - _feed_times.get("gift", 0.0) > 60:
        _feed_times["gift"] = now
        FEED_DIAG["stage"] = "gift"
        _with_deadline(fetch_gift_nifty, 12, "gift")

    nifty_chg = updated_chgs.get("NIFTY")
    vix_p = (q.get("VIX") or nse_data.get("VIX") or (None, None))[0]
    nas_chg = (q.get("NAS") or (None, None))[1]
    asia = [c for c in ((q.get("NIKKEI") or (None, None))[1], (q.get("HANGSENG") or (None, None))[1]) if c is not None]
    crude_p, crude_chg = q.get("CRUDE") or (None, None)
    usdinr_p = (q.get("USDINR") or (None, None))[0]
    news_items = []
    FEED_DIAG["stage"] = "news"
    if news_fut:
        try:
            news_items = news_fut.result(timeout=10) or []
        except Exception:
            news_items = []

    news_score = 0
    for n in news_items:
        tl = n["title"].lower()
        if any(w in tl for w in BULL_WORDS):
            news_score += 5
        if any(w in tl for w in BEAR_WORDS):
            news_score -= 5

    FEED_DIAG["stage"] = "lock"
    if not state_lock.acquire(timeout=8):
        FEED_DIAG["stage"] = "lock-timeout"
        return updated_ticks, source_used
    try:
        if updated_ticks:
            runtime["last_market_fetch_ts"] = time.time()
        runtime["market_source"] = source_used
        for k, v in updated_ticks.items():
            old_val = runtime["ticks"].get(k)
            if old_val:
                runtime["prev_ticks"][k] = old_val
            last_real = PRICE_SEEN.get(k)
            if last_real is not None and float(last_real) != float(v):
                PRICE_MOVE[k] = time.time()
            PRICE_SEEN[k] = v
            runtime["ticks"][k] = v
        for k, c in updated_chgs.items():
            runtime["tick_changes"][k] = c
        mi = runtime["market_intel"]
        if vix_p:
            mi["india_vix"] = vix_p
            VIX_HIST.append((time.time(), float(vix_p)))
            del VIX_HIST[:-60]
        if nas_chg is not None:
            mi["us_nasdaq"] = f"{'+' if nas_chg >= 0 else ''}{nas_chg}%"
        if asia:
            mi["asia_chg"] = round(sum(asia) / len(asia), 2)
            mi["asia"] = f"Nikkei {(q.get('NIKKEI') or (0, 0))[1]:+}% • Hang Seng {(q.get('HANGSENG') or (0, 0))[1]:+}%"
        # Pehle yahan NIFTY ka % hi "GIFT NIFTY" likh diya jata tha (nakli). Ab sirf asli NSE IX bhav.
        if GIFT["ltp"] and time.time() - GIFT["at"] < 1200:
            gp = GIFT["pct"] or 0.0
            mi["gift_nifty"] = f"{GIFT['ltp']:,.2f} ({'+' if gp >= 0 else ''}{gp}%)"
        else:
            mi["gift_nifty"] = "--"
        if crude_p:
            mi["crude_oil"] = f"${crude_p} ({'+' if (crude_chg or 0) >= 0 else ''}{crude_chg or 0}%)"
        if usdinr_p:
            mi["usd_inr"] = f"₹{usdinr_p}"
        if news_items:
            mi["news_list"] = news_items
            mi["headline"] = news_items[0]["title"]

        vix_val = mi["india_vix"] or 14.0
        score = max(5, min(95, 50 + int((nifty_chg or 0) * 12) + int((nas_chg or 0) * 10) + news_score))
        mi["ai_score"] = score
        if vix_val >= 20.0:
            mi["sentiment"], mi["ai_note"] = "HIGH_RISK", "India VIX > 20! Heavy volatility. Study Guard protecting entries."
        elif score >= 60:
            mi["sentiment"], mi["ai_note"] = "BULLISH", f"Study Score {score}/100: Bullish bias."
        elif score <= 40:
            mi["sentiment"], mi["ai_note"] = "BEARISH", f"Study Score {score}/100: Bearish bias."
        else:
            mi["sentiment"], mi["ai_note"] = "NEUTRAL", f"Study Score {score}/100: Range-bound market."
        mi["last_updated"] = now_ist().strftime("%H:%M:%S")
    finally:
        state_lock.release()
    FEED_DIAG["stage"] = "done"
    return updated_ticks, source_used


def _safe_log(msg, level):
    if state_lock.acquire(timeout=5):
        try:
            add_log(msg, level)
        finally:
            state_lock.release()


def real_market_data_loop(gen=0):
    last_note, was_down = 0.0, False
    while FEED_GEN["n"] == gen:
        FEED_DIAG["beat"] = time.time()
        try:
            ticks, src = sync_market_data_once(include_news=True)
            if ticks:
                if was_down:
                    was_down = False
                    _safe_log(f"Market feed wapas chalu ({src}).", "SUCCESS")
            else:
                was_down = True
                if time.time() - last_note > 180:
                    last_note = time.time()
                    _safe_log(f"Market feed nahi mila — Yahoo: {FEED_DIAG['yahoo']} | NSE: {FEED_DIAG['nse']}. Dobara try ho raha hai.", "WARN")
        except Exception as e:
            print(f"Market loop error: {e}")
            if time.time() - last_note > 180:
                last_note = time.time()
                _safe_log(f"Market loop error: {str(e)[:80]}", "ERROR")
        FEED_DIAG["beat"] = time.time()
        time.sleep(15)


def feed_watchdog_loop():
    """Feed loop 90s tak na chale to naya loop chalu karo aur log me batao kis step par atka tha."""
    while True:
        time.sleep(20)
        try:
            if time.time() - FEED_DIAG.get("beat", 0) > 90:
                stuck_at = FEED_DIAG.get("stage")
                FEED_GEN["n"] += 1
                FEED_DIAG["restarts"] += 1
                FEED_DIAG["beat"] = time.time()
                t = threading.Thread(target=real_market_data_loop, args=(FEED_GEN["n"],), daemon=True, name="vt-feed")
                t.start()
                _BG["threads"]["feed"] = t
                _safe_log(f"Feed loop atka tha (step: {stuck_at}) — watchdog ne naya loop chalu kiya (#{FEED_DIAG['restarts']}).", "WARN")
        except Exception as e:
            print(f"Watchdog error: {e}")


def get_effective_risk(s):
    sl = float(s.get("stop_loss_pct", 6.0))
    tgt = float(s.get("target_pct", 18.0))
    tsl = float(s.get("trailing_sl_pct", 3.0))
    if s.get("_risk_agent"):
        return sl, tgt, tsl  # Risk Agent ne bazaar dekh kar pehle hi tay kiya (VIX bhi shamil)
    if not s.get("ai_dynamic_risk", True):
        return sl, tgt, tsl
    vix = runtime["market_intel"].get("india_vix") or 14.0
    sent = runtime["market_intel"].get("sentiment", "NEUTRAL")
    if vix >= 18.0 or sent == "HIGH_RISK":
        return min(sl, 4.0), min(tgt, 12.0), 2.0
    if sent in ("BULLISH", "BEARISH"):
        return min(sl, 5.5), max(tgt, 18.0), 3.0
    return min(sl, 4.5), min(tgt, 14.0), 2.5


def _idx_now(sym):
    """Index ka sabse taaza bhav: Kotak live (websocket/2 sec, 5 sec tak taaza) — warna aam feed (15 sec).
    Khule trade ke niyam (turant kaatna, nuksaan-seema, Smart Target, waapsi) isi se chalte hain."""
    if time.time() - LIVE_IDX["at"] <= 5 and LIVE_IDX["ticks"].get(sym):
        return float(LIVE_IDX["ticks"][sym])
    return runtime["ticks"].get(sym)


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
    scored = []
    for inst in ("NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX"):
        spot_chg = float(runtime["tick_changes"].get(inst, 0.0))
        step_move = get_index_spot_move_pct(inst)
        scored.append((abs(spot_chg) + abs(step_move) * 10.0, spot_chg + step_move * 5.0, inst))
    scored.sort(key=lambda x: x[0], reverse=True)
    _, dir_bias, inst = scored[0]
    spot = runtime["ticks"].get(inst)
    if not spot:
        return None, None, None   # asli bhav abhi nahi — likha hua (nakli) bhav nahi lete
    step = STEP_MAP[inst]
    atm = int(round(spot / step) * step)
    opt_type = "CE" if dir_bias >= 0 else "PE"
    return f"{inst} {atm} {opt_type}", LOT_MAP[inst], f"Market Study ({inst} {opt_type})"


NSE_HOLIDAYS = {"2026-12-25"}   # 🎄 F&O chhutti — NSE ki list se din me 2 baar khud bharti (neeche _refresh_holidays)
_HOLI_AT = {"at": 0.0, "msg": "--"}


def _refresh_holidays():
    """NSE ki F&O trading-holiday list (holiday-master). Na mile to purani list hi rahe."""
    if time.time() - _HOLI_AT["at"] < 43200:
        return
    _HOLI_AT["at"] = time.time()
    data, err = _nse_json("holiday-master", {"type": "trading"})
    rows = (data or {}).get("FO") or [] if isinstance(data, dict) else []
    got = set()
    for r in rows:
        try:
            got.add(datetime.strptime(str(r.get("tradingDate", ""))[:11], "%d-%b-%Y").strftime("%Y-%m-%d"))
        except Exception:
            continue
    if got:
        NSE_HOLIDAYS.update(got)
        _HOLI_AT["msg"] = f"NSE se {len(got)} chhutti"
    else:
        _HOLI_AT["msg"] = f"NSE list nahi mili ({err or 'khali'})"


def is_market_session(s):
    t = now_ist()
    if t.weekday() >= 5:
        return False, "WEEKEND"
    if t.strftime("%Y-%m-%d") in NSE_HOLIDAYS:
        return False, "HOLIDAY"
    hm = t.strftime("%H:%M")
    if hm < s.get("market_open", "09:15"):
        return False, "PRE_OPEN"
    if hm >= s.get("market_close", "15:15"):
        return False, "CLOSED"
    return True, "OPEN"



# ================================================================ LIVE INDEX (Kotak, har ~1-2 sec)
# Chart/chip ke saath khule trade ke niyam (turant kaatna, nuksaan-seema, Smart Target) bhi isi se — _idx_now(). Entry ka faisla 15-sec feed + Analyst se.
LIVE_IDX = {"ticks": {}, "at": 0.0, "msg": "--"}


def live_index_loop():
    s, s_at = DEFAULT_SETTINGS, 0.0
    while True:
        try:
            if time.time() - s_at > 30:
                s, s_at = db_get("settings", DEFAULT_SETTINGS), time.time()
            if not is_market_session(s)[0]:
                LIVE_IDX["msg"] = "market band"
                time.sleep(20)
                continue
            if KotakFeed is not None:
                wsi = KotakFeed.index(5.0)
                if wsi:
                    LIVE_IDX["ticks"].update(wsi)
                    LIVE_IDX.update(at=time.time(), msg="Kotak live tick (websocket)")
                    time.sleep(1)
                    continue
            kotak = [decrypt_broker(b) for b in db_get("brokers", []) if b.get("trade_permission")
                     and str(b.get("broker_type", "")).upper() == "KOTAK_NEO"]
            fn = getattr(UniversalBrokerEngine, "get_index_ltp", None)
            got = fn(kotak[0]) if kotak and callable(fn) else {}
            if got:
                LIVE_IDX["ticks"].update(got)
                LIVE_IDX.update(at=time.time(), msg="Kotak live")
            else:
                LIVE_IDX["msg"] = "Kotak index bhav nahi mila" if kotak else "Kotak ON nahi"
                time.sleep(8)
        except Exception as e:
            LIVE_IDX["msg"] = type(e).__name__
            time.sleep(8)
        time.sleep(2)


# ================================================================ PRICE ALERTS
ALERT_EVENTS = []   # [{"seq", "at", "text"}] — app me awaaz/toast ke liye
_ALERT_SEQ = {"n": 0}
ALERT_SYMS = ("NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX", "GIFT")


def _alert_price(sym):
    if sym == "GIFT":
        return GIFT["ltp"] if GIFT["ltp"] and time.time() - GIFT["at"] < 1200 else None
    if time.time() - LIVE_IDX["at"] < 15 and LIVE_IDX["ticks"].get(sym):
        return float(LIVE_IDX["ticks"][sym])
    v = runtime["ticks"].get(sym)
    return float(v) if v else None


def alert_loop():
    while True:
        time.sleep(2)
        try:
            alerts = db_get("alerts", [])
            changed = False
            for a in alerts:
                if not a.get("active"):
                    continue
                px = _alert_price(a.get("sym"))
                if not px:
                    continue
                hit = px >= float(a["price"]) if a.get("cond") == "above" else px <= float(a["price"])
                if hit:
                    a["active"], a["fired_at"], a["fired_px"] = False, now_ist().strftime("%d-%b %H:%M:%S"), round(px, 2)
                    changed = True
                    txt = f"🔔 ALERT: {a['sym']} {'upar gaya' if a.get('cond') == 'above' else 'neeche gaya'} {a['price']} (abhi {round(px, 2)})" + (f" — {a['note']}" if a.get("note") else "")
                    _ALERT_SEQ["n"] += 1
                    ALERT_EVENTS.append({"seq": _ALERT_SEQ["n"], "at": a["fired_at"], "text": txt})
                    del ALERT_EVENTS[:-20]
                    with state_lock:
                        add_log(txt, "SUCCESS")
            if changed:
                db_set("alerts", alerts)
        except Exception as e:
            print(f"Alert loop error: {e}")


# ================================================================ RISK AGENT (bazaar ke hisaab se risk settings AUTO)
RISK_AGENT = {"at": 0.0, "regime": "--", "vals": {}, "why": "Abhi tay nahi hua (market khulne par har 2 min)", "sig": ""}
RISK_AGENT_KEYS = ("stop_loss_pct", "target_pct", "trailing_sl_pct", "reentry_gap_min", "cool_losses", "cool_minutes",
                   "range_exhaust_pct", "max_open_positions", "last_entry", "expiry_cutoff", "max_spread_pct",
                   "max_slip_pct", "vix_spike_pct", "straddle_decay_pct")


def _clamp(v, lo, hi):
    return max(lo, min(hi, v))


def _risk_agent_calc(s, regime, hm=None, realized=None, ledger=None):
    """Smart AUTO ki bazaar-halat + VIX + samay + aapke apne trade dekh kar saari trading settings tay karna.
    Paise wali seema (Capital, Max Loss, Profit Target), PAPER/LIVE, brokerage aur market ka samay kabhi nahi chhuta.
    PAPER aur LIVE dono me ek jaisa chalta hai."""
    #          sl  tgt tsl gap cn  cm  rx  mo aakhri   spread straddle
    base = {"TREND": (8, 20, 4, 5, 2, 30, 90, 2, "14:45", 3.0, 18),
            "RANGE": (6, 12, 3, 10, 2, 45, 80, 1, "14:15", 2.5, 12),
            "MIXED": (7, 15, 3, 8, 2, 45, 85, 2, "14:30", 3.0, 15)}.get(regime, (8, 16, 3, 5, 2, 45, 85, 2, "14:30", 3.0, 15))
    sl, tgt, tsl, gap, cn, cm, rx, mo, last_e, spread, strad = base
    exp_cut, slip, vsp = "14:00", 3.0, 4.0
    ml_f = {"TREND": 1.0, "RANGE": 0.6, "MIXED": 0.8}.get(regime, 0.8)  # Max Loss: aapki seema ka kitna hissa
    pt_f = {"TREND": 1.0, "RANGE": 0.6, "MIXED": 0.8}.get(regime, 0.8)  # Profit Target: sideways me jaldi munafa bacha lo
    cap_pct = {"TREND": 50, "RANGE": 30, "MIXED": 40}.get(regime, 30)  # LIVE: Kotak fund ka kitna % kaam me
    why = [f"bazaar {regime}"]
    rp = float(runtime.get("realized_pnl") or 0) if realized is None else float(realized)
    intel = runtime["market_intel"]
    vix = float(intel.get("india_vix") or 0) or None
    if (vix and vix >= 18) or intel.get("sentiment") == "HIGH_RISK":
        sl, tgt, gap, cn, mo = sl + 2, tgt + 4, gap + 5, 1, 1
        last_e, exp_cut, spread, slip, vsp = min(last_e, "14:00"), "13:30", 4.0, 4.0, 6.0
        ml_f *= 0.7
        cap_pct *= 0.7
        why.append(f"VIX uncha ({vix}) — SL dheela, 1 trade, 1 nuksaan par rok, 2 baje tak entry")
    elif vix and vix <= 12:
        tgt, vsp = tgt - 2, 3.0
        why.append(f"VIX kam ({vix}) — chhota target")
    hm = hm or now_ist().strftime("%H:%M")
    late_cap = False
    if hm >= "14:00":
        late_cap = True
        why.append("2 baje ke baad — pehla target 12% (theta)" + ("; tezi rahi to 🚀 Smart Target aage badhayega" if s.get("smart_target_on", True) else ""))
    elif hm >= "12:00" and any(expiry_today(x) for x in ANALYST_IDX):
        late_cap = True
        why.append("expiry din — pehla target 12% (bhav tez pighalta)" + ("; tezi rahi to 🚀 Smart Target aage badhayega, chhat nahi" if s.get("smart_target_on", True) else ""))
    led = (db_get("trade_ledger", None) or []) if ledger is None else ledger
    days = sorted({r.get("d") for r in led if r.get("d")})[-5:]
    rows = [r for r in led if r.get("d") in days]
    if len(rows) >= 4:
        hits = len([r for r in rows if "STOP-LOSS" in str(r.get("why", "")).upper()])
        if hits / len(rows) >= 0.6:
            sl += 2
            why.append(f"pichhle {len(rows)} me {hits} trade SL par kate — SL thoda dheela")
    ml = abs(float(s.get("daily_max_loss", 500) or 500))
    if rp <= -0.5 * ml:
        mo, gap = 1, gap + 10
        why.append("aaj ka nuksaan Max Loss ka aadha — dheere (1 trade, lamba gap)")
    sl = round(_clamp(sl, 5, 12), 1)
    tgt = max(_clamp(tgt, 10, 30), sl * 1.5)  # munafa hamesha nuksaan ka kam se kam 1.5 guna
    if late_cap:
        # Sabse aakhir me: dopahar/expiry me target max 12%, aur 1.5 guna bana rahe isliye SL max 8%
        sl = min(sl, 8.0)
        tgt = 12.0
    vals = {
        "stop_loss_pct": sl,
        "target_pct": round(tgt, 1),
        "trailing_sl_pct": round(_clamp(tsl, 2, 6), 1),
        "reentry_gap_min": int(_clamp(gap, 3, 30)),
        "cool_losses": int(_clamp(cn, 1, 3)),
        "cool_minutes": int(_clamp(cm, 15, 90)),
        "range_exhaust_pct": int(rx),
        "max_open_positions": int(_clamp(mo, 1, 2)),
        "last_entry": last_e,
        "expiry_cutoff": exp_cut,
        "max_spread_pct": spread,
        "max_slip_pct": slip,
        "vix_spike_pct": vsp,
        "straddle_decay_pct": strad,
    }
    user_ml = abs(float(s.get("daily_max_loss", 500) or 500))
    ml_f = _clamp(ml_f, 0.5, 1.0)  # kabhi aapki seema se zyada nahi, kabhi aadhe se kam nahi
    vals["daily_max_loss"] = round(user_ml * ml_f)
    # 🛡️ capital ke hisaab se: din ka nuksaan capital ke DAY_LOSS_CAP_PCT% se zyada nahi (8k capital par ₹2000 = 25% bahut zyada)
    try:
        capv = float(s.get("daily_capital", 0) or 0)
        if s.get("mode") == "LIVE":
            lc = (trade_capital(s, "LIVE")[0] or 0)
            capv = min(capv, lc) if capv and lc else (lc or capv)
    except Exception:
        capv = float(s.get("daily_capital", 0) or 0)
    dlp = float(s.get("day_loss_cap_pct", DAY_LOSS_CAP_PCT) or DAY_LOSS_CAP_PCT)
    if s.get("day_loss_cap_on", True) and capv > 0 and vals["daily_max_loss"] > capv * dlp / 100.0:
        vals["daily_max_loss"] = max(100, round(capv * dlp / 100.0))
        why.append(f"capital ₹{int(capv)} ka {dlp:g}% = din ki Max Loss ₹{vals['daily_max_loss']}")
    user_pt = abs(float(s.get("daily_profit_target", 1500) or 1500))
    if hm >= "14:00":
        pt_f *= 0.8  # din ke aakhri ghante me jo mila use bachana
    vals["daily_profit_target"] = round(user_pt * _clamp(pt_f, 0.5, 1.0))
    if rp <= -0.5 * user_ml:
        cap_pct *= 0.7
    vals["live_cap_pct"] = int(_clamp(cap_pct, 20, 50))
    return vals, why


def risk_agent_run(s, regime):
    """Asli app: Risk Agent ka hisaab (_risk_agent_calc) + log + RISK_AGENT me rakhna. GIFT Lab sirf _risk_agent_calc chalata hai."""
    vals, why = _risk_agent_calc(s, regime)
    sig = f"{regime}|" + "|".join(str(vals[k]) for k in RISK_AGENT_KEYS) + f"|{vals['daily_max_loss']}|{vals['daily_profit_target']}|{vals['live_cap_pct']}"
    if sig != RISK_AGENT["sig"]:
        with state_lock:
            add_log(f"🛡️ Risk Agent: SL {vals['stop_loss_pct']}% | Target {vals['target_pct']}% | Trail {vals['trailing_sl_pct']}% | "
                    f"gap {vals['reentry_gap_min']} min | max {vals['max_open_positions']} trade | Max Loss Rs.{vals['daily_max_loss']}"
                    f"{(' (🔒 aaj nuksaan ho chuka — Rs.' + str(int(runtime['ml_floor'])) + ' se upar nahi)') if runtime.get('ml_floor') and float(vals['daily_max_loss']) > float(runtime['ml_floor']) else ''} | Profit Target Rs.{vals['daily_profit_target']} | LIVE fund {vals['live_cap_pct']}% (kyon: {'; '.join(why)})", "INFO")
    RISK_AGENT.update(at=time.time(), regime=regime, vals=vals, why="; ".join(why), sig=sig)
    return vals


def eff_settings(s):
    """Risk Agent ON + taaza faisla (10 min ke andar) = uski values; warna aapki manual values."""
    if not s.get("risk_agent_on", True) or not RISK_AGENT["vals"] or time.time() - RISK_AGENT["at"] > 600:
        return s
    return _ml_floor(_eff_merge(s, RISK_AGENT["vals"]), float(runtime.get("realized_pnl") or 0) + float(runtime.get("unrealized_pnl") or 0), runtime)


def _ml_floor(m, total, store):
    """🔒 Din me nuksaan ho chuka ho to Risk Agent ka Max Loss sirf ghat sakta hai, badh nahi sakta
    (21 Dec: RANGE↔MIXED par ₹1200↔₹1600 — ghaate ke baad seema chupke se badh jaati thi). Asli app aur Lab dono."""
    ml = abs(float(m.get("daily_max_loss", 500) or 500))
    fl = store.get("ml_floor")
    if total < 0:
        if fl and ml > float(fl):
            m = dict(m, daily_max_loss=float(fl), _ml_floor=True)
            ml = float(fl)
        store["ml_floor"] = min(float(fl), ml) if fl else ml
    elif fl and ml > float(fl):
        m = dict(m, daily_max_loss=float(fl), _ml_floor=True)   # din ka nuksaan bhar gaya tab bhi aaj ki ghati seema hi
    return m


def _eff_merge(s, vals):
    """Aapki setting + Risk Agent ki values (paise ki seema sirf ghat sakti hai) — asli app aur GIFT Lab dono."""
    m = dict(s)
    m.update(vals)
    # Max Loss: Agent sirf aapki likhi seema ke andar ghata sakta hai, badha kabhi nahi
    user_ml = abs(float(s.get("daily_max_loss", 500) or 500))
    m["daily_max_loss"] = min(user_ml, float(vals.get("daily_max_loss", user_ml)))
    user_pt = abs(float(s.get("daily_profit_target", 1500) or 1500))
    m["daily_profit_target"] = min(user_pt, float(vals.get("daily_profit_target", user_pt)))
    m["_risk_agent"] = True
    return m


def master_auto_apply(rep):
    """Master Agent ke high/med sujhav khud lagana — sirf surakshit keys; LIVE/PAPER kabhi nahi badalta, Max Loss sirf ghata sakta."""
    done, skipped = [], []
    with state_lock:
        cur = db_get("settings", DEFAULT_SETTINGS)
        for f in rep.get("findings", []):
            d = dict(f.get("apply") or {})
            if cur.get("risk_agent_on", True):
                agent_keys = [k for k in d if k in RISK_AGENT_KEYS]
                if agent_keys:
                    skipped.append(f.get("label") or ",".join(agent_keys))
                    for k in agent_keys:
                        d.pop(k)
            if not d or f.get("lvl") not in ("high", "med") or "mode" in d or any(k not in _MASTER_APPLY_OK for k in d):
                continue
            if "daily_max_loss" in d and float(d["daily_max_loss"]) > float(cur.get("daily_max_loss", 500)):
                continue
            cur.update(d)
            done.append(f.get("label") or ", ".join(f"{k}={v}" for k, v in d.items()))
        if done:
            db_set("settings", cur)
            add_log("🧠 Master Agent (AUTO apply): " + " | ".join(done) + " — Risk tab me kabhi bhi badal sakte hain.", "SUCCESS")
        if skipped:
            add_log("🧠 Master Agent: " + " | ".join(skipped) + " — nahi lagaya, kyunki ye Risk Agent (AUTO) chala raha hai.", "INFO")
    return done


# ================================================================ MASTER AGENT (sab agent ka saar + sudhar ke sujhav)
def master_review():
    """Saare hisse ek saath padh kar (asli trades, kharcha, SL, samay, strategy, signal scoreboard, backtest study,
    health checks) kamiyan dhoondhna + 1-tap sudhar. Niyam saaf hain — andaza ya vaada nahi."""
    s = db_get("settings", DEFAULT_SETTINGS)
    led = db_get("trade_ledger", None) or []
    days = sorted({r.get("d") for r in led if r.get("d")})[-5:]
    rows = [r for r in led if r.get("d") in days]
    today = now_ist().strftime("%Y-%m-%d")
    F = []

    def add(lvl, title, detail, apply=None, label=""):
        F.append({"lvl": lvl, "title": title, "detail": detail, "apply": apply, "label": label})

    n = len(rows)
    summ = {"days": len(days), "n": n}
    if n:
        net = sum(float(r.get("n", 0)) for r in rows)
        gross = sum(float(r.get("g", 0)) for r in rows)
        chg = sum(float(r.get("c", 0)) for r in rows)
        wins = [float(r["n"]) for r in rows if float(r.get("n", 0)) > 0]
        loss = [float(r["n"]) for r in rows if float(r.get("n", 0)) <= 0]
        aw = sum(wins) / len(wins) if wins else 0.0
        al = abs(sum(loss) / len(loss)) if loss else 0.0
        wr = round(len(wins) * 100 / n)
        sl_hits = len([r for r in rows if "STOP-LOSS" in str(r.get("why", "")).upper()])
        per_day = n / max(1, len(days))
        summ.update(net=round(net, 2), gross=round(gross, 2), charges=round(chg, 2), win_pct=wr,
                    avg_win=round(aw, 2), avg_loss=round(al, 2), per_day=round(per_day, 1))
        # 1. Jeet-haar ka anupaat
        need = al / (aw + al) * 100 if (aw + al) else 50
        if wins and loss and wr < need:
            add("high", f"Jeet {wr}% hai, par fayde ke liye kam se kam {round(need)}% chahiye",
                f"Ausat munafa ₹{round(aw)} vs ausat nuksaan ₹{round(al)}. Ya to jeet badhe ya nuksaan chhota ho.")
        # 2. SL bahut tight
        slp = float(s.get("stop_loss_pct", 6))
        if n >= 4 and sl_hits / n >= 0.6 and slp < 10:
            add("high", f"{sl_hits}/{n} trade Stop-Loss par kate — SL {slp}% bahut tight lagta hai",
                "Option ka bhav aam taur par 5-8% upar-neeche hota hai; itna tight SL shor (noise) me hi kat jata hai.",
                {"stop_loss_pct": min(12.0, round(slp + 3, 1)), "target_pct": max(float(s.get("target_pct", 18)), round((slp + 3) * 2, 1))},
                f"SL {min(12.0, round(slp + 3, 1))}% + Target {max(float(s.get('target_pct', 18)), round((slp + 3) * 2, 1))}%")
        # 3+4. Kharcha kha raha / bahut zyada trade → din me Auto trade ki seema (gap Risk Agent chalata hai, isliye wo nahi)
        heavy_cost = gross > 0 and chg / gross > 0.3
        if heavy_cost or per_day > 8:
            sug = max(3, min(8, int(per_day * 0.6)))
            cur_mtd = int(s.get("max_trades_day", 6) or 6)
            head = (f"Kharcha munafe ka {round(chg / gross * 100)}% kha raha hai" if heavy_cost else "") + \
                   (" · " if heavy_cost and per_day > 8 else "") + (f"din me ausat {round(per_day, 1)} trade" if per_day > 8 else "")
            det = f"{n} trade me ₹{round(chg)} kharcha. Kam par achhe trade behtar — din me Auto trade ki seema lagayein."
            if cur_mtd <= sug:
                add("low", "✅ " + head, det + f" (Lag chuka: din me max {cur_mtd} Auto trade — purane din ka hisaab hai)")
            else:
                add("med", head, det, {"max_trades_day": sug}, f"Din me max {sug} Auto trade")
        # 5. Samay ke hisaab se nuksaan
        late = [r for r in rows if str(r.get("t", "")) >= "14:00"]
        if len(late) >= 3 and sum(float(r.get("n", 0)) for r in late) < 0 and str(s.get("last_entry", "14:45")) > "14:00":
            add("med", f"2 baje ke baad ke {len(late)} trade kul nuksaan me",
                "Din ke aakhir me option ka samay-ghatav (theta) tez hota hai.", {"last_entry": "14:00"}, "Aakhri entry 14:00")
        early = [r for r in rows if str(r.get("t", "")) < "09:45"]
        if len(early) >= 3 and sum(float(r.get("n", 0)) for r in early) < 0:
            fe = str(s.get("first_entry", "09:45"))
            if fe >= "09:45":
                add("low", f"✅ 9:45 se pehle ke {len(early)} trade nuksaan me the",
                    f"Lag chuka: Pehli Auto entry {fe} — ye purane trade ka hisaab hai.")
            else:
                add("med", f"9:45 se pehle ke {len(early)} trade nuksaan me",
                    "Shuru ke 15-30 min bahut uthal-puthal hoti hai — pehli Auto entry 9:45 ke baad.", {"first_entry": "09:45"}, "Pehli entry 09:45")
        # 6. Strategy / index ke hisaab se
        by_st, by_sym = {}, {}
        for r in rows:
            by_st.setdefault(r.get("st") or "?", []).append(float(r.get("n", 0)))
            by_sym.setdefault(str(r.get("sym", "?")).split()[0], []).append(float(r.get("n", 0)))
        summ["by_strategy"] = {k: {"n": len(v), "net": round(sum(v), 2)} for k, v in by_st.items()}
        summ["by_index"] = {k: {"n": len(v), "net": round(sum(v), 2)} for k, v in by_sym.items()}
        for k, v in by_sym.items():
            if len(v) >= 4 and sum(v) < 0 and len([x for x in v if x > 0]) / len(v) < 0.4:
                if s.get("data_agent_on", True):
                    add("low", f"✅ {k} par {len(v)} trade, kul ₹{round(sum(v))} — is index par system kamzor",
                        "📊 Data Agent chalu hai: pichhle 10 din me 5+ trade, jeet 40% se kam aur ghata ho to is index par Auto entry khud band karta hai.")
                else:
                    add("med", f"{k} par {len(v)} trade, kul ₹{round(sum(v))} — is index par system kamzor",
                        "📊 Data Agent chalu karein — ghaate wale index par Auto entry khud band karega.", {"data_agent_on": True}, "Data Agent ON")
    else:
        add("low", "Abhi asli (PAPER/LIVE) trade ka data nahi", "Kuch din Auto chalne dein — tab Master Agent asli kamiyan bata payega.")
    # 7. Settings ki jaanch
    if str(s.get("strategy_mode")) != "AUTO":
        add("low", "Strategy manual chuni hui hai", "Smart AUTO bazaar ki halat dekh kar (TREND/RANGE/MIXED) khud chunta hai.",
            {"strategy_mode": "AUTO"}, "Smart AUTO chalu")
    if not s.get("bt_agent_on", True):
        add("low", "Backtest Agent ka AUTO apply band hai", "Nuksaan wali strategy apne aap nahi rukegi.", {"bt_agent_on": True}, "Agent ON")
    cap, ml = float(s.get("daily_capital", 0)), float(s.get("daily_max_loss", 0))
    if cap and ml > cap * 0.2:
        add("high", f"Din ka Max Loss ₹{round(ml)} capital ₹{round(cap)} ka {round(ml / cap * 100)}% hai",
            "Ek din me 10% se zyada capital khona bachaav ke liye theek nahi.", {"daily_max_loss": round(cap * 0.1)}, f"Max Loss ₹{round(cap * 0.1)}")
    if s.get("mode") == "LIVE":
        pd = [r for r in led if r.get("mode") == "PAPER"]
        if len({r.get("d") for r in pd}) < 5 or sum(float(r.get("n", 0)) for r in pd) <= 0:
            add("high", "LIVE chalu hai par PAPER ka 5 din ka fayde wala record nahi",
                "Pehle PAPER me saabit karein, phir chhote paise se LIVE.", {"mode": "PAPER"}, "PAPER par wapas")
    # 8. Signal scoreboard
    try:
        sb = analyst_snapshot().get("scoreboard") or []
        weak = [x for x in sb if x["n"] >= 20 and x["w"] * 100 / x["n"] < 50]
        strong = [x for x in sb if x["n"] >= 20 and x["w"] * 100 / x["n"] >= 60]
        if weak:
            add("low", "Kamzor signal (50% se kam sahi): " + ", ".join(f"{x['name']} {round(x['w'] * 100 / x['n'])}%" for x in weak[:5]),
                "Inka wazan Scoreboard apne aap 0 kar deta hai — sirf jaankari.")
        if strong:
            summ["strong_signals"] = [f"{x['name']} {round(x['w'] * 100 / x['n'])}%" for x in strong[:5]]
    except Exception:
        pass
    # 9. Backtest Agent
    st = bt_study_get()
    if st.get("res"):
        summ["bt_ok"] = [f"{sy}:{k}" for sy, v in st["res"].items() for k, r in v.items() if r.get("ok") and not bt_today_off(sy, k)]
    off = TODAY_LIVE.get("off") if TODAY_LIVE.get("day") == today else {}
    if off:
        add("low", "Aaj band ki gayi strategy: " + ", ".join(off), "Backtest Agent ne aaj ke taaze nateeje dekh kar roka.")
    # 10. Health
    try:
        for h in run_health_checks():
            if str(h.get("status", "")).upper() in ("FAIL", "ERROR"):
                add("high", f"Health: {h.get('name') or h.get('id')}", str(h.get("msg") or h.get("detail") or "")[:160])
    except Exception:
        pass
    order = {"high": 0, "med": 1, "low": 2}
    F.sort(key=lambda x: order.get(x["lvl"], 3))
    rep = {"at": now_ist().strftime("%d-%b %H:%M"), "summary": summ, "findings": F[:12]}
    db_set("master_review", rep)
    return rep


_MASTER_APPLY_OK = {"stop_loss_pct", "target_pct", "reentry_gap_min", "last_entry", "strategy_mode", "bt_agent_on",
                    "daily_max_loss", "mode", "max_trades_day", "first_entry", "data_agent_on"}


# ================================================================ DAY RANGE EXHAUSTION GUARD
_DAYRANGE = {}


_DAYINFO = {}   # sym -> pichhle din ka high/low/close + aaj ka open (Yahoo daily; day_range_used bharta hai)


def day_range_used(sym):
    """(aaj ki High-Low / pichhle 5 din ki ausat High-Low * 100, ausat). Data na mile to (None, None)."""
    hit = _DAYRANGE.get(sym)
    if hit and time.time() - hit[0] < 120:
        return hit[1], hit[2]
    try:
        enc = requests.utils.quote(INDEX_YAHOO[sym], safe="")
        r = _http.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc}?interval=1d&range=15d", timeout=(3, 6))
        res = r.json()["chart"]["result"][0]
        q = res["indicators"]["quote"][0]
        today = now_ist().strftime("%Y-%m-%d")
        days, full = [], []
        for i, t in enumerate(res.get("timestamp") or []):
            h, l = q["high"][i], q["low"][i]
            if h is None or l is None:
                continue
            dd_ = datetime.fromtimestamp(t, IST).strftime("%Y-%m-%d")
            days.append((dd_, float(h), float(l)))
            full.append((dd_, float(h), float(l), q["open"][i], q["close"][i]))
        past = [d for d in days if d[0] < today][-5:]
        cur = [d for d in days if d[0] == today]
        pf = [x for x in full if x[0] < today]
        cf = [x for x in full if x[0] == today]
        if pf and cf and pf[-1][4] and cf[-1][3]:
            _DAYINFO[sym] = {"pdh": pf[-1][1], "pdl": pf[-1][2], "pdc": float(pf[-1][4]), "open": float(cf[-1][3]), "at": time.time()}
        if len(past) < 3 or not cur:
            return None, None
        adr = sum(h - l for _, h, l in past) / len(past)
        used = round((cur[-1][1] - cur[-1][2]) / adr * 100, 1) if adr > 0 else None
        _DAYRANGE[sym] = (time.time(), used, round(adr, 1))
        return used, round(adr, 1)
    except Exception:
        return None, None


# ================================================================ STRATEGY BOT + BACKTEST
# Auto ki strategy chunein. ANALYST = 15 signal (default). Baaki teeno sirf index candles par —
# inka purane 60 din par backtest ho sakta hai (Analyst ka nahi, kyonki purana OI data free nahi milta).
STRATEGIES = {
    "AUTO": "🧠 Smart AUTO — bazaar ki halat dekh kar khud chune",
    "ANALYST": "Super Analyst (15 signal) — default",
    "ANALYST_EMA": "Super Analyst + EMA trend sath ho tabhi (zyada sakht, kam trade)",
    "ORB": "Opening Range Breakout (9:15-9:30 ka High/Low toote)",
    "EMA_CROSS": "EMA 9/21 cross (5 min)",
    "RSI_REV": "RSI palat (30 se upar = CALL, 70 se neeche = PUT)",
}
_CANDLE_CACHE = {}


def _candles_5m(sym, rng="5d"):
    key = (sym, rng)
    hit = _CANDLE_CACHE.get(key)
    if hit and time.time() - hit[0] < (60 if rng in ("1d", "2d", "5d") else 900):
        return hit[1]
    enc = requests.utils.quote(INDEX_YAHOO[sym], safe="")
    r = _http.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc}?interval=5m&range={rng}", timeout=(3, 8))
    if r.status_code != 200:
        return []
    res = r.json()["chart"]["result"][0]
    q = res["indicators"]["quote"][0]
    out = []
    for i, t in enumerate(res.get("timestamp") or []):
        o, h, l, c = q["open"][i], q["high"][i], q["low"][i], q["close"][i]
        if None in (o, h, l, c):
            continue
        dt = datetime.fromtimestamp(t, IST)
        out.append({"t": t, "d": dt.strftime("%Y-%m-%d"), "hm": dt.strftime("%H:%M"), "o": o, "h": h, "l": l, "c": c})
    _CANDLE_CACHE[key] = (time.time(), out)
    return out


def strat_signal(strategy, day_candles, i, state):
    """Candle i (us din ki list me) par +1 (CALL) / -1 (PUT) / 0. state = us din ka chhota yaad-rakhna."""
    c = day_candles
    hm = c[i]["hm"]
    if strategy == "ORB":
        if hm < "09:30":
            return 0
        if "orh" not in state:
            first = [x for x in c[:i] if x["hm"] < "09:30"]
            if len(first) < 3:
                return 0
            state["orh"], state["orl"] = max(x["h"] for x in first), min(x["l"] for x in first)
        if state.get("done"):
            return 0
        if c[i]["c"] > state["orh"]:
            state["done"] = True
            return 1
        if c[i]["c"] < state["orl"]:
            state["done"] = True
            return -1
        return 0
    closes = [x["c"] for x in c[:i + 1]]
    hist = state.get("hist", []) + closes
    if strategy == "EMA_CROSS":
        if len(hist) < 25:
            return 0
        e9, e21 = _ema(hist[-60:], 9), _ema(hist[-60:], 21)
        p9, p21 = _ema(hist[-61:-1], 9), _ema(hist[-61:-1], 21)
        if p9 <= p21 and e9 > e21:
            return 1
        if p9 >= p21 and e9 < e21:
            return -1
        return 0
    if strategy == "RSI_REV":
        if len(hist) < 20:
            return 0
        r_now, r_prev = _rsi(hist), _rsi(hist[:-1])
        if r_now is None or r_prev is None:
            return 0
        if r_prev < 30 <= r_now:
            return 1
        if r_prev > 70 >= r_now:
            return -1
        return 0
    return 0


def run_backtest(sym, strategy, days=30, sl_pct=0.25, tgt_pct=0.5, max_bars=12, fresh=False):
    """Index points par: entry signal candle ke close par, SL/Target index % me, max 1 ghanta, 15:15 se pehle band.
    fresh=True: taaza 5-din data (1 min purana) — aaj ke din ka live hisaab."""
    candles = _candles_5m(sym, "5d" if fresh else "60d")
    if not candles:
        return {"ok": False, "error": "Yahoo se purane candle nahi mile. Thodi der baad try karein."}
    by_day = {}
    for x in candles:
        if "09:15" <= x["hm"] < "15:30":
            by_day.setdefault(x["d"], []).append(x)
    day_keys = sorted(by_day)[-int(days):]
    trades = []
    prev_closes = [x["c"] for d0 in sorted(by_day) if day_keys and d0 < day_keys[0] for x in by_day[d0]][-120:]
    for d in day_keys:
        dc = by_day[d]
        state = {"hist": prev_closes[-60:]}
        i, open_t = 0, None
        while i < len(dc):
            if open_t is None:
                if dc[i]["hm"] < "15:00":
                    sig = strat_signal(strategy, dc, i, state)
                    if sig:
                        open_t = {"d": d, "in_hm": dc[i]["hm"], "dir": sig, "px": dc[i]["c"], "i": i}
            else:
                e = open_t["px"]
                sl = e * (1 - sl_pct / 100) if open_t["dir"] > 0 else e * (1 + sl_pct / 100)
                tg = e * (1 + tgt_pct / 100) if open_t["dir"] > 0 else e * (1 - tgt_pct / 100)
                x = dc[i]
                hit_sl = x["l"] <= sl if open_t["dir"] > 0 else x["h"] >= sl
                hit_tg = x["h"] >= tg if open_t["dir"] > 0 else x["l"] <= tg
                ex, why = None, ""
                if hit_sl:
                    ex, why = sl, "SL"
                elif hit_tg:
                    ex, why = tg, "Target"
                elif i - open_t["i"] >= max_bars or x["hm"] >= "15:10" or i == len(dc) - 1:
                    ex, why = x["c"], "Samay"
                if ex is not None:
                    pts = (ex - e) * open_t["dir"]
                    trades.append({"d": d, "in": open_t["in_hm"], "out": x["hm"], "side": "CALL" if open_t["dir"] > 0 else "PUT",
                                   "pts": round(pts, 2), "why": why})
                    open_t = None
            i += 1
        prev_closes = (prev_closes + [x["c"] for x in dc])[-120:]
    if not trades:
        return {"ok": True, "sym": sym, "strategy": strategy, "days": len(day_keys), "n": 0, "trades": [],
                "note": "Is samay me koi signal nahi bana."}
    wins = [t for t in trades if t["pts"] > 0]
    tot = sum(t["pts"] for t in trades)
    run, peak, dd = 0.0, 0.0, 0.0
    for t in trades:
        run += t["pts"]
        peak = max(peak, run)
        dd = min(dd, run - peak)
    lot = LOT_MAP.get(sym, 1)
    return {"ok": True, "sym": sym, "strategy": strategy, "name": STRATEGIES.get(strategy, strategy), "days": len(day_keys),
            "n": len(trades), "wins": len(wins), "win_pct": round(len(wins) * 100 / len(trades)),
            "total_pts": round(tot, 2), "avg_pts": round(tot / len(trades), 2), "max_dd_pts": round(dd, 2),
            "approx_rs": round(tot * 0.5 * lot), "lot": lot, "trades": trades[-60:][::-1],
            "note": f"Index points par andaza (SL {sl_pct}%, Target {tgt_pct}%, max {max_bars * 5} min). ₹ = points × 0.5 delta × lot ({lot}) — kharcha shamil nahi."}


# ================================================================ BACKTEST AGENT (khud study, khud apply)
BT_STRATS = ("ORB", "RSI_REV", "EMA_CROSS")
_BT_LOCK = threading.Lock()


def bt_study_run():
    """Har index x har strategy: PURANA (55 din) + TAAZA (10 din) backtest. Dono fayde me + jeet >=45% = ✅ (apply layak)."""
    with _BT_LOCK:
        res = {}
        for sym in ANALYST_IDX:
            res[sym] = {}
            for st in BT_STRATS:
                row = {}
                for key, days in (("long", 55), ("recent", 10), ("d3", 3)):
                    try:
                        r = run_backtest(sym, st, days)
                        row[key] = {"pts": r.get("total_pts", 0) or 0, "win": r.get("win_pct", 0) or 0,
                                    "dd": r.get("max_dd_pts", 0) or 0, "n": r.get("n", 0) or 0}
                    except Exception:
                        row[key] = {"pts": 0, "win": 0, "dd": 0, "n": 0}
                lg, rc, d3 = row["long"], row["recent"], row["d3"]
                # Naye data ko zyada wazan: 55 din fayde me + (10 din aur 3 din ka mila-jula) bhi fayde me
                row["ok"] = bool(lg["n"] >= 8 and lg["pts"] > 0 and lg["win"] >= 45 and (0.5 * rc["pts"] + 0.5 * d3["pts"]) >= 0)
                row["score"] = round(lg["pts"] / max(1.0, abs(lg["dd"])), 2)
                res[sym][st] = row
        study = {"day": now_ist().strftime("%Y-%m-%d"), "at": now_ist().strftime("%d-%b %H:%M"), "res": res}
        db_set("bt_study", study)
        good = [f"{sy}:{st}" for sy, v in res.items() for st, r in v.items() if r["ok"]]
        with state_lock:
            add_log("🔬 Backtest Agent: aaj ki study poori — apply layak: " + (", ".join(good) if good else "koi nahi (sirf Super Analyst chalega)"), "INFO")
        return study


TODAY_LIVE = {"at": 0.0, "res": {}, "off": {}}   # aaj ka live hisaab + aaj band strategies


def today_live_run():
    """Har 15 min: AAJ ke candles par har strategy kaisi chal rahi hai + app ke apne aaj ke asli trade.
    Aaj 2+ trade me nuksaan wali strategy baaki din ke liye band (sirf aaj)."""
    today = now_ist().strftime("%Y-%m-%d")
    res, off = {}, {}
    for sym in ANALYST_IDX:
        res[sym] = {}
        for st in BT_STRATS:
            try:
                r = run_backtest(sym, st, 1, fresh=True)
                tr = [t for t in (r.get("trades") or []) if t.get("d") == today]
                pts = round(sum(t["pts"] for t in tr), 2)
                losses = len([t for t in tr if t["pts"] < 0])
            except Exception:
                tr, pts, losses = [], 0.0, 0
            res[sym][st] = {"n": len(tr), "pts": pts, "loss": losses}
            if len(tr) >= 2 and losses >= 2 and pts < 0:
                off[f"{sym}:{st}"] = f"aaj {losses} nuksaan ({pts} pts)"
    # App ke apne aaj ke band trade (asli bhav) — strategy ke naam se
    try:
        mine = [r for r in (db_get("trade_ledger", None) or []) if r.get("d") == today]
        for st in BT_STRATS + ("ANALYST_EMA",):
            name = STRATEGIES.get(st, st)[:30]
            rows = [r for r in mine if r.get("st") == name]
            lost = [r for r in rows if float(r.get("n", 0)) < 0]
            if len(lost) >= 2 and sum(float(r.get("n", 0)) for r in rows) < 0:
                for sym in ANALYST_IDX:
                    off[f"{sym}:{st}"] = f"app ke aaj {len(lost)} asli trade nuksaan me"
    except Exception:
        pass
    new_off = set(off) - set(TODAY_LIVE.get("off", {}))
    TODAY_LIVE.update(at=time.time(), res=res, off=off, day=today)
    if new_off:
        with state_lock:
            add_log("🔬 Agent (aaj ka live hisaab): band kiya — " + ", ".join(f"{k} ({off[k]})" for k in sorted(new_off)), "WARN")


def bt_today_off(sym, st):
    return TODAY_LIVE.get("day") == now_ist().strftime("%Y-%m-%d") and f"{sym}:{st}" in (TODAY_LIVE.get("off") or {})


def bt_study_get():
    return db_get("bt_study", {}) or {}


def bt_ok(sym, st):
    if bt_today_off(sym, st):
        return False  # aaj ke taaze data me fail — aaj band
    r = ((bt_study_get().get("res") or {}).get(sym) or {}).get(st)
    return bool(r and r.get("ok"))


SMART = {"strategy": "ANALYST", "regime": "--", "why": "Abhi tay nahi hua", "at": 0.0, "bt": {}, "bt_day": ""}


def smart_decide():
    """Bazaar ki halat (TREND / RANGE / MIXED) + pichhle 20 din ka backtest dekh kar strategy chunna.
    Niyam saaf hain (andaza nahi): trend me trend-wali strategy, range me palat-wali (sirf agar uska backtest fayde me ho),
    gadbad din me Super Analyst (WAIT nahi — Super Analyst apne munafe/bharose ke niyam se tay karta hai)."""
    today = now_ist().strftime("%Y-%m-%d")
    study = bt_study_get()
    if study.get("day") != today:
        study = bt_study_run()
    bt = {st: (study.get("res", {}).get("NIFTY", {}).get(st) or {}).get("long", {}) for st in BT_STRATS}
    SMART.update(bt={k: {"pts": v.get("pts", 0), "win": v.get("win", 0)} for k, v in bt.items()}, bt_day=today)
    agent_on = bool(db_get("settings", DEFAULT_SETTINGS).get("bt_agent_on", True))
    good = lambda st: (not agent_on) or (bt_ok("NIFTY", st) and float((bt.get(st) or {}).get("win", 0) or 0) >= 50)   # jeet 50%+ bhi
    candles = _candles_5m("NIFTY", "5d")
    hm = now_ist().strftime("%H:%M")
    sideways = False
    dd = ANALYST["idx"].get("NIFTY") or {}
    if (dd.get("straddle_decay") or 0) >= 10 and abs(float(runtime["tick_changes"].get("NIFTY") or 0)) < 0.3:
        sideways = True
    return _smart_regime(candles, today, hm, good, bt, sideways)


def _smart_regime(candles, today, hm, good, bt, sideways):
    """Smart AUTO ka niyam (asli app NIFTY candles par, GIFT Lab GIFT candles par — niyam ek hi)."""
    dc = [x for x in candles if x["d"] == today and "09:15" <= x["hm"] < "15:30"]
    if len(dc) < 4:
        return "ANALYST", "SHURUAAT", "Din abhi shuru — Super Analyst"
    first = [x for x in dc if x["hm"] < "09:30"] or dc[:3]   # Yahoo shuru ki candle chhod de to bhi crash nahi
    orh, orl = max(x["h"] for x in first), min(x["l"] for x in first)
    last = dc[-1]["c"]
    hist = [x["c"] for x in candles if x["d"] < today][-60:] + [x["c"] for x in dc]
    e9, e21 = _ema(hist[-60:], 9), _ema(hist[-60:], 21)
    gap_pct = abs(e9 - e21) / last * 100 if last else 0
    broke_up, broke_dn = last > orh, last < orl
    ema_up = e9 > e21
    # TREND: ORB toota + EMA usi taraf + EMA me saaf faasla
    if ((broke_up and ema_up) or (broke_dn and not ema_up)) and gap_pct >= 0.04 and not sideways:
        d = "upar" if broke_up else "neeche"
        if hm < "11:30" and good("ORB"):
            return "ORB", "TREND", f"ORB {d} toota, EMA sath — ORB (20 din: {bt['ORB']['pts']} pts)"
        return "ANALYST_EMA", "TREND", f"Trend {d} (EMA faasla {gap_pct:.2f}%) — Analyst + EMA sath"
    # RANGE: bhav ORB ke andar, EMA chipke hue, ya straddle pighal raha
    if (orl <= last <= orh and hm >= "10:30") or sideways or gap_pct < 0.015:
        if good("RSI_REV"):
            return "RSI_REV", "RANGE", f"Sideways bazaar — RSI palat (20 din: {bt['RSI_REV']['pts']} pts, jeet {bt['RSI_REV']['win']}%)"
        return "ANALYST", "RANGE", "Sideways bazaar, palat-strategy ka haal kharab — Super Analyst (munafe ka hisaab + chhote nuksaan ke niyam)"
    return "ANALYST", "MIXED", "Mila-jula bazaar — Super Analyst (15 signal)"


def smart_loop():
    while True:
        try:
            s = db_get("settings", DEFAULT_SETTINGS)
            if is_market_session(s)[0] and s.get("bt_agent_on", True) and bt_study_get().get("day") != now_ist().strftime("%Y-%m-%d"):
                bt_study_run()
            if is_market_session(s)[0] and s.get("bt_agent_on", True) and now_ist().strftime("%H:%M") >= "09:45" \
                    and time.time() - TODAY_LIVE["at"] > 900:
                today_live_run()
            hm_now = now_ist().strftime("%H:%M")
            if s.get("master_auto_on", True) and "15:35" <= hm_now < "16:30" \
                    and (db_get("master_review", {}) or {}).get("day") != now_ist().strftime("%Y-%m-%d"):
                rep = master_review()
                rep["day"] = now_ist().strftime("%Y-%m-%d")
                db_set("master_review", rep)
                with state_lock:
                    add_log(f"🧠 Master Agent: aaj ki review taiyar — {len(rep['findings'])} sujhav (AI Tools tab me dekhein).", "INFO")
                if s.get("master_auto_apply", False):
                    master_auto_apply(rep)
            smart_on = str(s.get("strategy_mode")) == "AUTO"
            if (smart_on or s.get("risk_agent_on", True)) and is_market_session(s)[0]:
                st, rg, why = smart_decide()
                # 🧷 Tehrav: bazaar ki halat 2 baar lagatar (≈4 min) nayi dikhe tabhi badlo — seema ke paas har 2 min
                #    MIXED→RANGE→TREND palatne se Max Loss / gap / max trade baar-baar badal rahe the (24 Dec 13:21-13:33)
                old_rg = SMART.get("regime")
                if rg != old_rg and old_rg not in ("--", "SHURUAAT", None) and rg != "SHURUAAT" \
                        and time.time() - float(SMART.get("at") or 0) <= 600:
                    if SMART.get("pend") != rg:
                        SMART["pend"] = rg
                        st, rg, why = SMART["strategy"], old_rg, SMART["why"]
                    else:
                        SMART["pend"] = None
                else:
                    SMART["pend"] = None
                if smart_on and (st != SMART["strategy"] or rg != SMART["regime"]):
                    with state_lock:
                        add_log(f"🧠 Smart AUTO: bazaar {rg} → {STRATEGIES.get(st, 'WAIT — trade nahi').split(' (')[0].split(' —')[0]} ({why})", "INFO")
                SMART.update(strategy=st, regime=rg, why=why, at=time.time())
                if s.get("risk_agent_on", True):
                    try:
                        risk_agent_run(s, rg)
                    except Exception as e:
                        RISK_AGENT.update(why=f"Risk Agent error: {type(e).__name__} — aapki manual values lag rahi hain")
        except Exception as e:
            SMART.update(why=f"Smart error: {type(e).__name__}")
        time.sleep(120)


def risk_loop():
    """Risk Agent apne alag loop me har 60 sec — Smart/Backtest ka bhari kaam dhima ho to bhi faisla taaza rahe."""
    while True:
        try:
            s = db_get("settings", DEFAULT_SETTINGS)
            if s.get("risk_agent_on", True) and is_market_session(s)[0]:
                fresh = SMART["at"] and time.time() - SMART["at"] <= 900 and SMART["regime"] not in ("--", "")
                risk_agent_run(s, SMART["regime"] if fresh else "MIXED")
        except Exception as e:
            RISK_AGENT.update(why=f"Risk Agent error: {type(e).__name__} — pichhla faisla / manual values")
        time.sleep(60)


def strategy_direction(sym, strategy):
    """Live: aaj ke 5m candles par strategy ka aakhri saaf signal (pichhli 2 candle me)."""
    try:
        candles = _candles_5m(sym, "5d")
    except Exception:
        return 0
    if not candles:
        return 0
    return _strategy_dir_from(candles, now_ist().strftime("%Y-%m-%d"), strategy)


def _strategy_dir_from(candles, today, strategy):
    """Strategy ka aakhri saaf signal (asli app NIFTY candles, GIFT Lab GIFT candles — niyam ek)."""
    dc = [x for x in candles if x["d"] == today and "09:15" <= x["hm"] < "15:30"]
    prev = [x["c"] for x in candles if x["d"] < today][-60:]
    if len(dc) < 2:
        return 0
    state = {"hist": prev}
    sig = 0
    for i in range(len(dc)):
        v = strat_signal(strategy, dc, i, state)
        if v and i >= len(dc) - 2:
            sig = v
    return sig


# ================================================================ SUPER ANALYST
# Broker apps (Kotak/Zerodha/Groww/Angel) ke "analysis" jo public data use karte hain, wahi yahan seedha:
# asli Option Chain OI, PCR, Max Pain, Support/Resistance (max OI), OI build-up, IV, EMA/RSI trend, FII/DII,
# VIX aur news. Har signal ka hit-rate Scoreboard me asli bhav par gina jata hai — wahi signal vote karta hai jo saabit ho.
ANALYST_IDX = ("NIFTY", "BANKNIFTY", "FINNIFTY")
ANALYST = {"idx": {}, "fii": {}, "msg": "Analyst shuru ho raha hai...", "at": 0.0, "host": "--"}
_analyst_lock = threading.Lock()
_NSE_HOSTS = ("https://www.nseindia.com", "https://www.nseindia.in")
SIGNALS = {
    "pcr": "PCR (Put/Call OI)",
    "oi_chg": "Aaj ka OI build-up",
    "max_pain": "Max Pain khinchav",
    "sr_zone": "Support/Resistance (max OI)",
    "ema": "EMA 9/21 trend (5m)",
    "rsi": "RSI 14 (5m)",
    "fii": "FII/DII net",
    "news": "News sentiment",
    "momentum": "Din ka momentum",
    "heavy": "Heavyweights (HDFC, Reliance, ICICI...)",
    "orb": "Opening Range Breakout (9:15-9:30)",
    "breadth": "Advance/Decline (kitne share upar)",
    "sector": "NIFTY-BANKNIFTY ek disha (sector sath)",
    "mtf": "Bada trend (15m + 1h EMA)",
    "asia": "Asian bazaar (Nikkei, Hang Seng)",
    "pdhl": "Kal ka High/Low toota",
    "gap": "Aaj ka gap (khulte waqt)",
    "vix": "VIX ki disha (dar ghata/badha)",
}
NEW_SIGNALS = {"pdhl", "gap", "vix"}   # naye sanket: 30 jaanch tak wazan 0 (pehle saabit, phir faisle me)
HEAVY = {  # index -> (Yahoo symbol, andazan weight)
    "NIFTY": (("HDFCBANK.NS", 13), ("RELIANCE.NS", 9), ("ICICIBANK.NS", 9), ("INFY.NS", 5), ("BHARTIARTL.NS", 5)),
    "BANKNIFTY": (("HDFCBANK.NS", 28), ("ICICIBANK.NS", 25), ("SBIN.NS", 9), ("KOTAKBANK.NS", 8), ("AXISBANK.NS", 8)),
    "FINNIFTY": (("HDFCBANK.NS", 30), ("ICICIBANK.NS", 25), ("BAJFINANCE.NS", 7), ("SBIN.NS", 7), ("KOTAKBANK.NS", 6)),
}
VIX_HIST = []  # (ts, vix) — VIX achanak uchhla to entry rok


def vix_spike(s):
    now = time.time()
    recent = [v for t, v in VIX_HIST if now - t <= 1800]
    if len(recent) < 2:
        return None
    lo, cur = min(recent), recent[-1]
    pct = (cur - lo) / lo * 100 if lo else 0
    return round(pct, 1) if pct >= float(s.get("vix_spike_pct", 4.0)) else None


BREADTH_NAME = {"NIFTY 50": "NIFTY", "NIFTY BANK": "BANKNIFTY", "NIFTY FINANCIAL SERVICES": "FINNIFTY"}
FUNDS = {"net": None, "msg": "--", "at": 0.0}


def fetch_heavyweights():
    syms = sorted({y for v in HEAVY.values() for y, _w in v})
    q = fast_quotes({y: y for y in syms})
    out = {}
    for idx, items in HEAVY.items():
        got = [(q[y][1] or 0.0, w) for y, w in items if q.get(y)]
        if len(got) >= 3:
            tw = sum(w for _c, w in got)
            out[idx] = {"chg": round(sum(c * w for c, w in got) / tw, 2), "up": sum(1 for c, _w in got if c > 0), "n": len(got)}
    return out


def fetch_breadth():
    data, err = _nse_json("allIndices")
    out = {}
    for item in (data or {}).get("data", []) if isinstance(data, dict) else []:
        k = BREADTH_NAME.get(item.get("index"))
        if k:
            adv, dec = _num(item.get("advances")) or 0, _num(item.get("declines")) or 0
            if adv + dec > 0:
                out[k] = {"adv": int(adv), "dec": int(dec), "ratio": round(adv / (adv + dec), 2)}
    return out


def expiry_today(sym):
    exp = (ANALYST["idx"].get(sym) or {}).get("expiry")
    if not exp:
        return False
    try:
        return datetime.strptime(exp, "%d-%b-%Y").date() == now_ist().date()
    except ValueError:
        return False


_PENDING = []  # scoreboard ke liye 15 min baad jaanchne wale signal
STRADDLE_OPEN = {}  # index -> (din, 9:20 ke baad pehla ATM straddle)


def _nse_session(host):
    sess = requests.Session()
    sess.headers.update(HTTP_HEADERS)
    sess.headers["Referer"] = f"{host}/option-chain"
    sess.get(f"{host}/option-chain", timeout=6)
    return sess


def _nse_json(path, params=None):
    last = "--"
    hosts = [ANALYST["host"]] + [h for h in _NSE_HOSTS if h != ANALYST["host"]] if ANALYST["host"] in _NSE_HOSTS else list(_NSE_HOSTS)
    for host in hosts:
        try:
            sess = _nse_session(host)
            r = sess.get(f"{host}/api/{path}", params=params, timeout=10)
            if r.status_code == 200 and r.text.strip().startswith(("{", "[")):
                ANALYST["host"] = host
                return r.json(), None
            last = f"HTTP {r.status_code}"
        except Exception as e:
            last = type(e).__name__
    return None, last


def fetch_option_chain_nse(sym):
    info, err = _nse_json("option-chain-contract-info", {"symbol": sym})
    if not info or not info.get("expiryDates"):
        return None, f"{sym}: expiry list nahi mili ({err})"
    expiry = info["expiryDates"][0]
    data, err = _nse_json("option-chain-v3", {"type": "Indices", "symbol": sym, "expiry": expiry})
    rows = ((data or {}).get("records") or {}).get("data") or []
    if not rows:
        return None, f"{sym}: option chain khali ({err})"
    spot = _num(((data or {}).get("records") or {}).get("underlyingValue")) or float(runtime["ticks"].get(sym) or 0)
    strikes = []
    for row in rows:
        if row.get("expiryDates") not in (None, expiry):
            continue
        k = _num(row.get("strikePrice"))
        if not k:
            continue
        ce, pe = row.get("CE") or {}, row.get("PE") or {}
        strikes.append((k, _num(ce.get("openInterest")) or 0.0, _num(pe.get("openInterest")) or 0.0,
                        _num(ce.get("changeinOpenInterest")) or 0.0, _num(pe.get("changeinOpenInterest")) or 0.0,
                        _num(ce.get("impliedVolatility")) or 0.0, _num(pe.get("impliedVolatility")) or 0.0,
                        _num(ce.get("lastPrice")) or 0.0, _num(pe.get("lastPrice")) or 0.0,
                        _opt_prev(ce), _opt_prev(pe)))
    if len(strikes) < 5:
        return None, f"{sym}: strikes kam mile"
    strikes.sort()
    tot_ce = sum(x[1] for x in strikes)
    tot_pe = sum(x[2] for x in strikes)
    # Max Pain: jis strike par option kharidne walon ka kul fayda sabse kam
    best_k, best_pay = None, None
    for k, *_ in strikes:
        pay = sum(max(0.0, k - s_) * ce_oi + max(0.0, s_ - k) * pe_oi for s_, ce_oi, pe_oi, *_r in strikes)
        if best_pay is None or pay < best_pay:
            best_k, best_pay = k, pay
    step = STEP_MAP[sym]
    near = [x for x in strikes if abs(x[0] - spot) <= step * 10]
    atm = min(strikes, key=lambda x: abs(x[0] - spot))
    return {
        "expiry": expiry, "spot": round(spot, 2),
        "pcr": round(tot_pe / tot_ce, 2) if tot_ce else None,
        "max_pain": int(best_k) if best_k else None,
        # Resistance = bhav ke UPAR sabse bada CALL OI; Support = bhav ke NEECHE sabse bada PUT OI
        "resistance": int(max([x for x in (near or strikes) if x[0] >= spot] or near or strikes, key=lambda x: x[1])[0]),
        "support": int(max([x for x in (near or strikes) if x[0] <= spot] or near or strikes, key=lambda x: x[2])[0]),
        "ce_oi_chg": int(sum(x[3] for x in near)), "pe_oi_chg": int(sum(x[4] for x in near)),
        "atm_iv": round(((atm[5] or 0) + (atm[6] or 0)) / (2 if atm[5] and atm[6] else 1), 1),
        "ts": str(((data or {}).get("records") or {}).get("timestamp") or "")[:20],
        "at": time.time(),
        # Option Chain screen ke liye ATM ke aas-paas ki strikes (NSE ka LTP + OI)
        "chain": [{"k": int(x[0]), "ce": x[7] or None, "pe": x[8] or None, "ce_oi": int(x[1]), "pe_oi": int(x[2]),
                   "ce_pc": x[9], "pe_pc": x[10]}
                  for x in strikes if abs(x[0] - spot) <= step * 15],
    }, None


def _opt_prev(leg):
    """Option ka pichhle din ka close = NSE lastPrice − change (din bhar ek hi rehta hai; Kotak ke live bhav se ₹/% isi par)."""
    lp, ch = _num(leg.get("lastPrice")), _num(leg.get("change"))
    if lp is None or ch is None:
        return None
    pc = round(lp - ch, 2)
    return pc if pc > 0 else None


def fetch_fii_dii():
    data, err = _nse_json("fiidiiTradeReact")
    if not isinstance(data, list):
        return None, f"FII/DII nahi mila ({err})"
    out = {}
    for row in data:
        cat = str(row.get("category", "")).upper()
        key = "fii" if "FII" in cat or "FPI" in cat else ("dii" if "DII" in cat else None)
        if key:
            out[key] = _num(row.get("netValue"))
            out["date"] = str(row.get("date", ""))[:15]
    if "fii" not in out:
        return None, "FII/DII format badal gaya"
    out["at"] = time.time()
    return out, None


def _ema(vals, n):
    k, e = 2.0 / (n + 1), None
    for v in vals:
        e = v if e is None else (v - e) * k + e
    return e


def _rsi(vals, n=14):
    if len(vals) < n + 1:
        return None
    gains = losses = 0.0
    for a, b in zip(vals[-n - 1:-1], vals[-n:]):
        d = b - a
        gains, losses = gains + max(d, 0), losses + max(-d, 0)
    if losses == 0:
        return 100.0
    return round(100 - 100 / (1 + gains / losses), 1)


def fetch_tech(sym):
    """Yahoo 5-minute candles se EMA 9/21 aur RSI 14."""
    try:
        enc = requests.utils.quote(INDEX_YAHOO[sym], safe="")
        r = _http.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc}?interval=5m&range=2d", timeout=(3, 5))
        if r.status_code != 200:
            return None
        res = r.json()["chart"]["result"][0]
        qt = res["indicators"]["quote"][0]
        closes = [c for c in qt["close"] if c]
        # Opening Range: aaj ki pehli 3 candle (9:15-9:30 IST) ka High/Low
        today = now_ist().date()
        orb = [(h, l) for t, h, l in zip(res.get("timestamp") or [], qt.get("high") or [], qt.get("low") or [])
               if h and l and datetime.fromtimestamp(t, IST).date() == today
               and datetime.fromtimestamp(t, IST).strftime("%H:%M") < "09:30"]
        return _tech_calc(closes, orb, now_ist().strftime("%H:%M"))
    except Exception:
        return None


def _tech_calc(closes, orb, hm):
    """EMA 9/21, RSI 14 aur ORB High/Low — asli app (Yahoo NIFTY) aur GIFT Lab (GIFT candles) dono."""
    if len(closes) < 30:
        return None
    out = {"ema9": round(_ema(closes[-60:], 9), 2), "ema21": round(_ema(closes[-60:], 21), 2), "rsi": _rsi(closes), "at": time.time()}
    if len(orb) >= 3 and hm >= "09:30":
        out["orh"], out["orl"] = round(max(h for h, _l in orb), 2), round(min(l for _h, l in orb), 2)
    return out


def fetch_mtf(sym):
    """15-minute aur 1-hour candle ka EMA 9/21 — 'bade trend ke saath trade'."""
    out = {}
    for iv, rng in (("15m", "5d"), ("60m", "1mo")):
        try:
            enc = requests.utils.quote(INDEX_YAHOO[sym], safe="")
            r = _http.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{enc}?interval={iv}&range={rng}", timeout=(3, 5))
            if r.status_code != 200:
                continue
            closes = [c for c in r.json()["chart"]["result"][0]["indicators"]["quote"][0]["close"] if c]
            if len(closes) >= 25:
                out[iv] = 1 if _ema(closes[-60:], 9) > _ema(closes[-60:], 21) else -1
        except Exception:
            continue
    return out


def _votes(sym, d, fii, ctx=None):
    """Har signal ka vote: +1 tezi (CALL), -1 mandi (PUT), 0 saaf nahi.
    ctx (sirf GIFT Lab): spot / chg / n_chg / b_chg / heavy / breadth / mtf / sent / asia bahar se — asli app me ctx=None."""
    v, why = {}, {}
    c = ctx or {}
    spot = float(c["spot"]) if "spot" in c else float(runtime["ticks"].get(sym) or d.get("spot") or 0)
    step = STEP_MAP[sym]
    if d.get("pcr") is not None:
        v["pcr"] = 1 if d["pcr"] >= 1.2 else (-1 if d["pcr"] <= 0.8 else 0)
        why["pcr"] = f"PCR {d['pcr']}"
    if d.get("ce_oi_chg") is not None:
        ce, pe = d["ce_oi_chg"], d["pe_oi_chg"]
        v["oi_chg"] = 1 if pe > max(ce, 0) * 1.3 and pe > 0 else (-1 if ce > max(pe, 0) * 1.3 and ce > 0 else 0)
        why["oi_chg"] = "Put writing" if v["oi_chg"] > 0 else ("Call writing" if v["oi_chg"] < 0 else "OI santulit")
    if d.get("max_pain") and spot:
        diff = spot - d["max_pain"]
        v["max_pain"] = -1 if diff > step * 2 else (1 if diff < -step * 2 else 0)
        why["max_pain"] = f"Max Pain {d['max_pain']}"
    if d.get("support") and d.get("resistance") and spot:
        if abs(spot - d["support"]) / spot < 0.003:
            v["sr_zone"], why["sr_zone"] = 1, f"Support {d['support']} ke paas"
        elif abs(spot - d["resistance"]) / spot < 0.003:
            v["sr_zone"], why["sr_zone"] = -1, f"Resistance {d['resistance']} ke paas"
        else:
            v["sr_zone"], why["sr_zone"] = 0, f"S {d['support']} / R {d['resistance']}"
    t = d.get("tech") or {}
    if t.get("ema9") and t.get("ema21"):
        v["ema"] = 1 if t["ema9"] > t["ema21"] else -1
        why["ema"] = "EMA upar" if v["ema"] > 0 else "EMA neeche"
    if t.get("rsi") is not None:
        v["rsi"] = 1 if t["rsi"] <= 30 else (-1 if t["rsi"] >= 70 else 0)
        why["rsi"] = f"RSI {t['rsi']}"
    if fii.get("fii") is not None:
        v["fii"] = 1 if fii["fii"] >= 500 else (-1 if fii["fii"] <= -500 else 0)
        why["fii"] = f"FII {int(fii['fii'])} cr"
    sent = c["sent"] if "sent" in c else runtime["market_intel"].get("sentiment")
    v["news"] = 1 if sent == "BULLISH" else (-1 if sent == "BEARISH" else 0)
    chg = float(c["chg"]) if "chg" in c else float(runtime["tick_changes"].get(sym) or 0)
    v["momentum"] = 1 if chg >= 0.2 else (-1 if chg <= -0.2 else 0)
    why["momentum"] = f"Din {chg:+.2f}%"
    hv = c["heavy"] if "heavy" in c else (ANALYST.get("heavy") or {}).get(sym)
    if hv:
        v["heavy"] = 1 if hv["chg"] >= 0.3 and hv["up"] >= 3 else (-1 if hv["chg"] <= -0.3 and hv["up"] <= hv["n"] - 3 else 0)
        why["heavy"] = f"Heavyweights {hv['chg']:+.2f}% ({hv['up']}/{hv['n']} upar)"
    if t.get("orh") and t.get("orl") and spot:
        v["orb"] = 1 if spot > t["orh"] else (-1 if spot < t["orl"] else 0)
        why["orb"] = f"ORB {'upar toda' if v['orb'] > 0 else ('neeche toda' if v['orb'] < 0 else 'range ke andar')} ({t['orl']}-{t['orh']})"
    n_chg = float(c["n_chg"]) if "n_chg" in c else float(runtime["tick_changes"].get("NIFTY") or 0)
    b_chg = float(c["b_chg"]) if "b_chg" in c else float(runtime["tick_changes"].get("BANKNIFTY") or 0)
    if abs(n_chg) >= 0.15 and abs(b_chg) >= 0.15:
        v["sector"] = 1 if n_chg > 0 and b_chg > 0 else (-1 if n_chg < 0 and b_chg < 0 else 0)
        why["sector"] = "NIFTY-BANKNIFTY sath" if v["sector"] else "NIFTY-BANKNIFTY ulte (bharosa kam)"
    mt = (c["mtf"] if "mtf" in c else (ANALYST.get("mtf") or {}).get(sym)) or {}
    if len(mt) == 2:
        v["mtf"] = 1 if mt.get("15m") == 1 and mt.get("60m") == 1 else (-1 if mt.get("15m") == -1 and mt.get("60m") == -1 else 0)
        why["mtf"] = "15m+1h trend upar" if v["mtf"] > 0 else ("15m+1h trend neeche" if v["mtf"] < 0 else "15m/1h trend alag")
    ac = c["asia"] if "asia" in c else runtime["market_intel"].get("asia_chg")
    if ac is not None:
        v["asia"] = 1 if ac >= 0.5 else (-1 if ac <= -0.5 else 0)
        why["asia"] = f"Asia {ac:+.2f}%"
    br = c["breadth"] if "breadth" in c else (ANALYST.get("breadth") or {}).get(sym)
    if br:
        v["breadth"] = 1 if br["ratio"] >= 0.65 else (-1 if br["ratio"] <= 0.35 else 0)
        why["breadth"] = f"A/D {br['adv']}/{br['dec']}"
    if ctx is None:   # naye sanket sirf asli app me (Lab ke paas ye data nahi)
        di = _DAYINFO.get(sym) or {}
        if di and spot and time.time() - di.get("at", 0) < 3600:
            v["pdhl"] = 1 if spot > di["pdh"] else (-1 if spot < di["pdl"] else 0)
            why["pdhl"] = f"Kal ka High {round(di['pdh'])} upar toota" if v["pdhl"] > 0 else (f"Kal ka Low {round(di['pdl'])} neeche toota" if v["pdhl"] < 0 else "Kal ki range ke andar")
            gp = (di["open"] - di["pdc"]) / di["pdc"] * 100 if di["pdc"] else 0
            v["gap"] = 1 if gp >= 0.25 else (-1 if gp <= -0.25 else 0)
            why["gap"] = f"Gap {gp:+.2f}%"
        now_ = time.time()
        vr = [x for t_, x in VIX_HIST if now_ - t_ <= 1800]
        if len(vr) >= 2 and vr[0]:
            vc = (vr[-1] - vr[0]) / vr[0] * 100
            v["vix"] = 1 if vc <= -2 else (-1 if vc >= 2 else 0)
            why["vix"] = f"VIX 30 min me {vc:+.1f}%"
    return v, why


SIG_FAMILY = {"momentum": "chaal", "heavy": "chaal", "breadth": "chaal"}   # ek hi cheez naapte hain — milne par 1 hi gina jaye
SIG_FLIP_N = 100     # itni jaanch ke baad...
SIG_FLIP_MAX = 0.45  # ...jo sanket itna ya kam sahi (yani bazaar aksar ULTA chala) — use ulta padho (wazan minus)


SIG_STATS_VER = 2
SIG_BAD_PCT = ("momentum", "heavy", "asia", "sector", "news")   # 24 Dec tak inka % 5 din ka tha (news = NIFTY + Nasdaq %) (Yahoo galti) — purani jeet-ginti bekaar


def _sig_stats_migrated(stats):
    """📅 v4.5.2 se pehle ka 'din ka %' asal me 5 din ka tha — in 5 sanket ki purani jeet% (aur unka 'ulta' palat) usi galat
    data par bani thi. Ek baar inki ginti saaf: naye sahi data par 20 jaanch tak barabar wazan, phir khud seekhenge."""
    if not isinstance(stats, dict) or stats.get("_ver") == SIG_STATS_VER:
        return stats
    stats = {k: v for k, v in stats.items() if k not in SIG_BAD_PCT}
    stats["_ver"] = SIG_STATS_VER
    try:
        db_set("signal_stats", stats)
    except Exception:
        pass
    return stats


def signal_weights():
    """Har sanket ka wazan uske asli jeet% se: 55%+ = zyada wazan, ~50% = 0 (sikka), 45% se kam (100+ jaanch) = ULTA sanket (minus wazan).
    Jaise 'Din ka momentum' 42% sahi = bazaar 58% ulta chala — ab ulta padha jata hai (pehle 0 karke phenk dete the)."""
    stats = _sig_stats_migrated(db_get("signal_stats", {}))
    w = {}
    for k in SIGNALS:
        st = stats.get(k) or {}
        n, win = int(st.get("n", 0)), int(st.get("w", 0))
        if k in NEW_SIGNALS and n < 30:
            w[k] = 0.0                                   # ⏳ naya sanket — pehle 30 jaanch me saabit ho
        elif n < 20:
            w[k] = 0.5                                   # 20 jaanch tak barabar
        elif n >= SIG_FLIP_N and win / n <= SIG_FLIP_MAX:
            w[k] = round(max(-1.0, (win / n - 0.5) * 4), 2)   # 🔄 ulta sanket
        else:
            w[k] = round(max(0.0, min(1.0, (win / n - 0.5) * 4)), 2)
    return w


def analyst_decision(sym):
    d = ANALYST["idx"].get(sym)
    if not d or time.time() - d.get("at", 0) > 900:
        return {"dir": "WAIT", "score": 0.0, "conf": 0, "why": "Analyst data purana/nahi"}
    v, why = _votes(sym, d, ANALYST.get("fii") or {})
    return _analyst_combine(v, why)


def _analyst_combine(v, why):
    """Super Analyst ka faisla (asli app aur GIFT Lab dono yahi chalate hain)."""
    w = signal_weights()
    num = sum(v[k] * w.get(k, 0.5) for k in v)          # minus wazan = ulta sanket (vote palat jaata hai)
    # Neutral (0) signal aadha gina jata hai: ulte-seedhe signal ho to WAIT, sab ek taraf ho tabhi trade
    den = sum(abs(w.get(k, 0.5)) * (1.0 if v[k] else 0.5) for k in v) or 1.0
    score = round(num / den, 2)
    live = {SIG_FAMILY.get(k, k) for k in v if w.get(k, 0.5) != 0}          # jinka wazan hai (seedha ya ulta); ek parivaar = 1
    agreeing = [k for k in v if v[k] and w.get(k, 0.5) != 0 and (v[k] * w.get(k, 0.5) > 0) == (score > 0)]
    units = {SIG_FAMILY.get(k, k) for k in agreeing}
    need = 2 if len(live) <= 6 else 3      # pehle hamesha 3 — kamzor sanket 0 hone ke baad 3 ka milna lagbhag namumkin tha (din bhar WAIT)
    direction = "WAIT" if len(units) < need else ("BULL" if score >= 0.3 else ("BEAR" if score <= -0.3 else "WAIT"))
    # bharosa: score × saboot (ek-do halke sanket se 90%+ nahi dikhana)
    ev = min(1.0, sum(abs(w.get(k, 0.5)) for k in agreeing) / 0.8)
    conf = int(abs(score) * 100 * (0.5 + 0.5 * ev))
    top = [why[k] + (" (ulta)" if w.get(k, 0.5) < 0 else "") for k in sorted(v, key=lambda k: -abs(v[k] * w.get(k, 0.5))) if v[k] and k in why and w.get(k, 0.5) != 0][:3]
    return {"dir": direction, "score": score, "conf": conf, "votes": v, "why": ", ".join(top) or "Saaf signal nahi"}


def _wait_why(sym):
    """WAIT kyon: kaunse sanket TEZI, kaunse MANDI (wazan ke saath) — log me saaf dikhe, andaza na lagana pade."""
    d = ANALYST["idx"].get(sym)
    if not d or time.time() - d.get("at", 0) > 900:
        return f"({sym}: Analyst data purana)"
    v, _ = _votes(sym, d, ANALYST.get("fii") or {})
    w = signal_weights()
    dec = _analyst_combine(v, {})
    up = [k for k in v if v[k] * w.get(k, 0.5) > 0]
    dn = [k for k in v if v[k] * w.get(k, 0.5) < 0]
    live = {SIG_FAMILY.get(k, k) for k in v if w.get(k, 0.5) != 0}
    side = up if dec["score"] > 0 else dn
    fam, need = len({SIG_FAMILY.get(k, k) for k in side}), (2 if len(live) <= 6 else 3)
    return (f"[{sym}: score {dec['score']:+.2f} (trade ke liye ±0.30) · saath sanket {fam}/{need} | TEZI: {', '.join(up) or '-'} | "
            f"MANDI: {', '.join(dn) or '-'} | chup: {len(v) - len(up) - len(dn)}]")


def _score_pending():
    now = time.time()
    stats, changed, keep = None, False, []
    for p in _PENDING:
        if now - p["ts"] < 900:
            keep.append(p)
            continue
        cur = float(runtime["ticks"].get(p["sym"]) or 0)
        if not cur or not p["px"]:
            continue
        mv = (cur - p["px"]) / p["px"] * 100
        if abs(mv) < 0.05:
            continue  # bazaar hila hi nahi — na jeet na haar
        if stats is None:
            stats = _sig_stats_migrated(db_get("signal_stats", {}))
        st = stats.setdefault(p["sig"], {"n": 0, "w": 0})
        st["n"] += 1
        st["w"] += 1 if (mv > 0) == (p["vote"] > 0) else 0
        changed = True
    _PENDING[:] = keep[-500:]
    if changed:
        db_set("signal_stats", stats)


def analyst_loop():
    last_chain, last_fii, last_snap = 0.0, 0.0, 0.0
    while True:
        try:
            try:
                _refresh_holidays()
            except Exception:
                pass
            s = db_get("settings", DEFAULT_SETTINGS)
            is_open, _why = is_market_session(s)
            now = time.time()
            if now - last_chain > (180 if is_open else 1800):
                last_chain = now
                msgs = []
                for sym in ANALYST_IDX:
                    d, err = fetch_option_chain_nse(sym)
                    tech = fetch_tech(sym)
                    with _analyst_lock:
                        if d:
                            d["tech"] = tech or (ANALYST["idx"].get(sym) or {}).get("tech")
                            # ATM Straddle (CE+PE): subah ke muqable kitna pighla — sideways din pehchanne ke liye
                            atm_row = min(d.get("chain") or [{}], key=lambda r: abs(r.get("k", 0) - d["spot"])) if d.get("chain") else {}
                            if atm_row.get("ce") and atm_row.get("pe"):
                                d["straddle"] = round(atm_row["ce"] + atm_row["pe"], 1)
                                day = now_ist().strftime("%Y-%m-%d")
                                so = STRADDLE_OPEN.get(sym)
                                if is_open and now_ist().strftime("%H:%M") >= "09:20" and (not so or so[0] != day):
                                    STRADDLE_OPEN[sym] = (day, d["straddle"])
                                so = STRADDLE_OPEN.get(sym)
                                if so and so[0] == day and so[1]:
                                    d["straddle_open"] = so[1]
                                    d["straddle_decay"] = round((so[1] - d["straddle"]) / so[1] * 100, 1)
                            ANALYST["idx"][sym] = d
                        elif tech and sym in ANALYST["idx"]:
                            ANALYST["idx"][sym]["tech"] = tech
                    if err:
                        msgs.append(err)
                    time.sleep(2)
                ANALYST["msg"] = "; ".join(msgs) if msgs else "OK"
                ANALYST["at"] = now
            if now - last_fii > 1800:
                last_fii = now
                f, err = fetch_fii_dii()
                if f:
                    ANALYST["fii"] = f
            if now - ANALYST.get("heavy_at", 0) > (180 if is_open else 1800):
                ANALYST["heavy_at"] = now
                hv = fetch_heavyweights()
                if hv:
                    ANALYST["heavy"] = hv
                br = fetch_breadth()
                if br:
                    ANALYST["breadth"] = br
            if now - ANALYST.get("mtf_at", 0) > (600 if is_open else 3600):
                ANALYST["mtf_at"] = now
                mt = {sym: fetch_mtf(sym) for sym in ANALYST_IDX}
                ANALYST["mtf"] = {k: v for k, v in mt.items() if v}
            hm = now_ist().strftime("%H:%M")
            if is_open and "14:45" <= hm < "15:15" and ANALYST.get("iv_day") != now_ist().strftime("%Y-%m-%d"):
                # IV Rank ke liye roz ek baar ATM IV jama (20+ din baad rank milega)
                ANALYST["iv_day"] = now_ist().strftime("%Y-%m-%d")
                ivh = db_get("iv_hist", {})
                for sym in ANALYST_IDX:
                    iv = (ANALYST["idx"].get(sym) or {}).get("atm_iv")
                    if iv:
                        ivh.setdefault(sym, {})[ANALYST["iv_day"]] = iv
                        ivh[sym] = dict(sorted(ivh[sym].items())[-260:])
                db_set("iv_hist", ivh)
            if now - FUNDS["at"] > 300:
                FUNDS["at"] = now
                kb = [b for b in db_get("brokers", []) if b.get("trade_permission") and str(b.get("broker_type", "")).upper() == "KOTAK_NEO"]
                fn = getattr(UniversalBrokerEngine, "get_funds", None)
                if kb and callable(fn):
                    try:
                        fr = fn(decrypt_broker(kb[0]))
                        FUNDS.update(net=fr.get("net"), msg=fr.get("msg", "--"))
                        if fr.get("net") is not None:
                            FUNDS["ok_at"] = now
                    except Exception as e:
                        FUNDS["msg"] = f"Fund check error: {type(e).__name__}"
            if is_open and now - last_snap > 900:
                last_snap = now
                for sym in ANALYST_IDX:
                    dec = analyst_decision(sym)
                    px = float(runtime["ticks"].get(sym) or 0)
                    for k, vote in (dec.get("votes") or {}).items():
                        if vote:
                            _PENDING.append({"sym": sym, "sig": k, "vote": vote, "px": px, "ts": now})
            if is_open:
                _score_pending()
        except Exception as e:
            ANALYST["msg"] = f"Analyst error: {str(e)[:80]}"
        time.sleep(20)


def analyst_snapshot():
    out = {"msg": ANALYST["msg"], "at": now_ist().strftime("%H:%M:%S"), "fii": ANALYST.get("fii") or {}, "idx": {},
           "asia": runtime["market_intel"].get("asia")}
    for sym in ANALYST_IDX:
        d = dict(ANALYST["idx"].get(sym) or {})
        if d:
            d["age"] = int(time.time() - d.get("at", 0))
            d["decision"] = analyst_decision(sym)
            d["heavy"] = (ANALYST.get("heavy") or {}).get(sym)
            d["breadth"] = (ANALYST.get("breadth") or {}).get(sym)
            d["expiry_today"] = expiry_today(sym)
            hist = list((db_get("iv_hist", {}).get(sym) or {}).values())
            if len(hist) >= 20 and d.get("atm_iv"):
                lo, hi = min(hist), max(hist)
                d["iv_rank"] = int((d["atm_iv"] - lo) / (hi - lo) * 100) if hi > lo else 50
            d["iv_days"] = len(hist)
            d["mtf"] = (ANALYST.get("mtf") or {}).get(sym)
            d.pop("chain", None)
        out["idx"][sym] = d
    w = signal_weights()
    stats = db_get("signal_stats", {})
    out["scoreboard"] = [{"id": k, "name": nm, "n": int((stats.get(k) or {}).get("n", 0)), "w": int((stats.get(k) or {}).get("w", 0)),
                          "weight": round(w[k], 2), "new": k in NEW_SIGNALS and int((stats.get(k) or {}).get("n", 0)) < 30} for k, nm in SIGNALS.items()]
    return out


def pick_analyst_trades(s):
    """Saare saaf signal wale index, sabse mazboot pehle. Pehla capital/risk me fit na ho to Auto agla (sasta) try karta hai."""
    cands = []
    cutoff = s.get("expiry_cutoff", "14:00")
    strategy = str(s.get("strategy_mode", "ANALYST"))
    if strategy == "AUTO":
        if time.time() - SMART["at"] > 600:
            strategy = "ANALYST"  # Smart faisla purana/nahi — surakshit default
        else:
            strategy = SMART["strategy"]
        if strategy == "WAIT":
            return None
    lim = float(s.get("range_exhaust_pct", 85) or 0)
    da = data_agent_blocks(s)
    for sym in ANALYST_IDX:
        if sym in da:
            if time.time() - runtime.get("da_log_" + sym, 0) > 1800:
                runtime["da_log_" + sym] = time.time()
                add_log(f"📊 Data Agent: {sym} par Auto entry band — aapke apne {da[sym]} (ghate me). MANUAL karke chalu kar sakte hain.", "INFO")
            continue
        if expiry_today(sym) and now_ist().strftime("%H:%M") >= cutoff:
            continue  # Expiry ke din cutoff ke baad theta/IV crush — nayi entry nahi
        td_only = None
        if lim > 0:
            used, adr = day_range_used(sym)
            if used is not None and used >= lim:
                chg = float(runtime["tick_changes"].get(sym) or 0)
                td_only = _trend_day_ok(chg, analyst_decision(sym), (ANALYST["idx"].get(sym) or {}).get("tech")) if s.get("trend_day_on", True) else None
                if td_only:
                    runtime.setdefault("trend_day", {})[sym] = td_only
                    if time.time() - runtime.get("range_log_" + sym, 0) > 900:
                        runtime["range_log_" + sym] = time.time()
                        add_log(f"📏➡️ {sym} ausat chaal ka {used}% chal chuka, par saaf TREND ({'+' if chg > 0 else ''}{round(chg, 2)}%, Analyst + EMA saath) — "
                                f"sirf {'CALL' if td_only == 'BULL' else 'PUT'} (trend ki disha), aadhe risk par.", "INFO")
                else:
                    runtime.setdefault("trend_day", {}).pop(sym, None)
                    if time.time() - runtime.get("range_log_" + sym, 0) > 900:
                        runtime["range_log_" + sym] = time.time()
                        add_log(f"📏 {sym} aaj apni ausat chaal ka {used}% chal chuka (ausat {adr} points) — der se entry = trap ka khatra, {sym} chhoda.", "INFO")
                    continue
            else:
                runtime.setdefault("trend_day", {}).pop(sym, None)
        dd = ANALYST["idx"].get(sym) or {}
        if (dd.get("straddle_decay") or 0) >= float(s.get("straddle_decay_pct", 15)) and abs(float(runtime["tick_changes"].get(sym) or 0)) < 0.3:
            continue  # Premium pighal raha + index nahi hil raha = sideways din, option kharidna ghate ka
        if strategy in ("ORB", "EMA_CROSS", "RSI_REV"):
            sd = None
            if not (s.get("bt_agent_on", True) and bt_study_get().get("res") and not bt_ok(sym, strategy)):
                sd = strategy_direction(sym, strategy)   # Backtest Agent: haal me ghate wali strategy nahi
            if sd and runtime.get("need_conf"):
                # ⏳ nuksaan ke baad gap ke beech strategy ka signal bhi tabhi, jab Analyst usi disha me recovery-bharose (75%+) par ho
                d2 = analyst_decision(sym)
                if d2["dir"] != ("BULL" if sd > 0 else "BEAR") or int(d2.get("conf") or 0) < int(runtime["need_conf"]):
                    continue
            if sd:
                dav = analyst_decision(sym)
                if dav["dir"] == ("BEAR" if sd > 0 else "BULL") and int(dav.get("conf") or 0) >= ANALYST_VETO_CONF:
                    # ⚔️ do system ulta bol rahe (strategy CALL, Analyst saaf PUT ya ulta) — takraar me trade nahi
                    if time.time() - runtime.get("veto_log_" + sym, 0) > 600:
                        runtime["veto_log_" + sym] = time.time()
                        add_log(f"⚔️ {sym}: {strategy} {'CALL' if sd > 0 else 'PUT'} bol raha, par Analyst ulta ({dav['dir']} {dav['conf']}%) — takraar me trade nahi.", "INFO")
                    continue
                dec = {"dir": "BULL" if sd > 0 else "BEAR", "score": 1.0, "conf": 100, "why": STRATEGIES[strategy].split(" (")[0]}
            elif str(s.get("strategy_mode")) == "AUTO":
                # 🔀 Smart AUTO ki strategy chup hai — ek dhaanche me atke bina Super Analyst ka saaf signal bhi dekho
                dec = analyst_decision(sym)
                if dec["dir"] == "WAIT":
                    continue
                if s.get("trend_guard_on", True) and _trend_against(dec["dir"], float(runtime["tick_changes"].get(sym) or 0), (ANALYST["idx"].get(sym) or {}).get("tech")):
                    continue
                gw = _analyst_gate(s, sym, dec)
                if gw:
                    if time.time() - runtime.get("gate_log_" + sym, 0) > 600:
                        runtime["gate_log_" + sym] = time.time()
                        add_log(f"🎚️ {sym}: {gw} — trade nahi.", "INFO")
                    continue
                dec = dict(dec, why=dec["why"] + f" · {strategy} chup tha, Analyst ka signal")
            else:
                continue
        else:
            dec = analyst_decision(sym)
            if dec["dir"] == "WAIT":
                continue
            if s.get("trend_guard_on", True):
                tg = _trend_against(dec["dir"], float(runtime["tick_changes"].get(sym) or 0), (ANALYST["idx"].get(sym) or {}).get("tech"))
                if tg:
                    if time.time() - runtime.get("tg_log_" + sym, 0) > 900:
                        runtime["tg_log_" + sym] = time.time()
                        add_log(f"📉 Trend guard: {sym} {tg} — Analyst {'TEZI' if dec['dir'] == 'BULL' else 'MANDI'} {dec['conf']}% hote hue bhi "
                                f"{'CALL' if dec['dir'] == 'BULL' else 'PUT'} nahi (bazaar ke khilaaf daav).", "INFO")
                    continue
            gw = _analyst_gate(s, sym, dec)
            if gw:
                if time.time() - runtime.get("gate_log_" + sym, 0) > 600:
                    runtime["gate_log_" + sym] = time.time()
                    add_log(f"🎚️ {sym}: {gw} — trade nahi.", "INFO")
                continue
            if strategy == "ANALYST_EMA" and s.get("bt_agent_on", True) and bt_today_off(sym, "ANALYST_EMA"):
                continue
            if strategy == "ANALYST_EMA":
                t = (ANALYST["idx"].get(sym) or {}).get("tech") or {}
                if not (t.get("ema9") and t.get("ema21")) or (t["ema9"] > t["ema21"]) != (dec["dir"] == "BULL"):
                    continue  # EMA trend sath nahi — chhod do
        if td_only and dec["dir"] != td_only:
            continue   # 📏➡️ trend din: sirf trend ki disha ka trade
        cands.append((sym, dec))
    out = []
    for sym, dec in sorted(cands, key=lambda x: -abs(x[1]["score"])):
        spot = runtime["ticks"].get(sym) or 0
        if not spot:
            continue
        atm = int(round(spot / STEP_MAP[sym]) * STEP_MAP[sym])
        side = "CE" if dec["dir"] == "BULL" else "PE"
        label = "Analyst" if strategy.startswith("ANALYST") else strategy
        why = f"{label} {sym}: {'TEZI' if side == 'CE' else 'MANDI'} {dec['conf']}% ({dec['why']}) → {'CALL' if side == 'CE' else 'PUT'}"
        out.append((f"{sym} {atm} {side}", LOT_MAP[sym], "Super Analyst" if strategy.startswith("ANALYST") else STRATEGIES.get(strategy, strategy)[:30], side, why))
    return out


# ---------------------------------------------------------------- ORDER ROUTING
_OK_STATUS = {"OK", "SENT", "SUCCESS", "COMPLETE", "COMPLETED", "PLACED", "FILLED", "TRADED", "OPEN"}
_dispatch_flags = {"uncertain": False}


def _order_ok(res):
    if not isinstance(res, dict):
        return False
    if res.get("ok") is True:
        return True
    return str(res.get("status", "")).upper() in _OK_STATUS


def get_live_option_ltp(brokers, symbol):
    fn = getattr(UniversalBrokerEngine, "get_ltp", None) or getattr(UniversalBrokerEngine, "fetch_ltp", None)
    if not callable(fn):
        return None
    for b in brokers:
        if not b.get("trade_permission"):
            continue
        try:
            v = fn(decrypt_broker(b), symbol)
            v = float(v.get("ltp")) if isinstance(v, dict) else float(v)
            if v > 0:
                return round(v, 2)
        except Exception:
            continue
    return None


def pos_hold(p):
    """INTRADAY (aaj hi band) ya OVERNIGHT (agle din tak rakh sakte). Purani position: manual = OVERNIGHT."""
    return p.get("hold") or ("OVERNIGHT" if p.get("strategy") == "Manual Order" else "INTRADAY")


def pos_product(p):
    # Exit hamesha usi product se jisse entry hui (warna broker par ulta naya short ban sakta hai)
    return p.get("product") or "NRML"


def _slip_account_locked(symbol, expected, fill):
    """Slippage ka hisaab (state_lock ke andar). Din me 2 baar bada slippage = Auto entry aaj band."""
    if not expected or not fill:
        return
    slip = round((fill - expected) / expected * 100, 2)
    lim = float(db_get("settings", DEFAULT_SETTINGS).get("max_slip_pct", 3.0))
    today = now_ist().strftime("%Y-%m-%d")
    if runtime.get("slip_day") != today:
        runtime["slip_day"], runtime["slip_bad"], runtime["slip_pause"] = today, 0, False
    if slip > lim:
        runtime["slip_bad"] = runtime.get("slip_bad", 0) + 1
        add_log(f"⚠️ Slippage {slip}%: {symbol} socha ₹{expected} par bhara ₹{fill} (seema {lim}%).", "WARN")
        if runtime["slip_bad"] >= 2:
            runtime["slip_pause"] = True
            add_log("⛔ Aaj 2 baar bada slippage — Auto ki nayi entry aaj band. (Kal apne aap chalu)", "ERROR")


def dispatch_order(mode, brokers, symbol, side, qty, price, product="MIS"):
    permitted = [b for b in brokers if b.get("trade_permission")]
    if mode == "PAPER":
        tag = ", ".join(b.get("broker_name", "Demat").split()[0] for b in permitted) or "PAPER"
        return f"PAPER:{tag}", True
    if not permitted:
        return None, False
    routed, all_ok = [], True
    _dispatch_flags["uncertain"] = False
    _dispatch_flags["orders"] = []
    for b in permitted:
        name = b.get("broker_name", "Broker").split()[0]
        try:
            if side == "BUY" and float(price or 0) > 0:
                # MARKET ki jagah LIMIT + buffer: jhatke me mehnga bharav nahi; 4 sec me na bhare to cancel (_confirm_entry)
                lim = tick_round(float(price) * (1 + LIVE_BUY_BUFFER_PCT / 100.0), up=True)
                res = UniversalBrokerEngine.place_live_order(decrypt_broker(b), symbol, side, qty, lim, product=product, order_type="L")
            elif side == "SELL" and float(price or 0) > 0:
                # 📜 SEBI retail-algo niyam: API se MARKET order nahi (Kotak use limit bana deta hai, bhare ya na bhare pata nahi).
                #    Isliye khud LIMIT = bhav − 3% (turant bike); 4 sec me na bike to cancel aur agle round naye bhav par (_live_exit_verify_locked)
                lim = max(TICK_MIN, tick_round(float(price) * (1 - LIVE_SELL_BUFFER_PCT / 100.0)))
                res = UniversalBrokerEngine.place_live_order(decrypt_broker(b), symbol, side, qty, lim, product=product, order_type="L")
            else:
                res = UniversalBrokerEngine.place_live_order(decrypt_broker(b), symbol, side, qty, price, product=product)
        except Exception as e:
            res = {"ok": False, "status": "ERROR", "msg": str(e)[:80]}
        ok = _order_ok(res)
        if ok:
            _dispatch_flags["orders"].append({"bid": b.get("id"), "oid": res.get("order_id"), "name": name})
        all_ok = all_ok and ok
        routed.append(f"{name}:{'OK' if ok else res.get('status', 'FAIL')}")
        if not ok:
            if str(res.get("msg", "")).upper().startswith("UNCERTAIN"):
                _dispatch_flags["uncertain"] = True
            add_log(f"ORDER FAIL [{name}] {side} {symbol}: {res.get('msg') or res.get('status')}", "ERROR")
    return ", ".join(routed), all_ok


# ================================================================ LIVE SURAKSHA (Kotak par asli SL, double SELL nahi)
LIVE_BUY_BUFFER_PCT = float(os.environ.get("LIVE_BUY_BUFFER_PCT", "2"))   # entry limit = bhav + 2%
LIVE_SELL_BUFFER_PCT = float(os.environ.get("LIVE_SELL_BUFFER_PCT", "3"))  # exit limit = bhav − 3% (market order API se mana)
TICK_MIN = 0.05
LIVE_FILL_WAIT = 4.0          # itne sec me entry na bhare to bacha order cancel
SL_LIMIT_BUF_PCT = 5.0        # SL-M reject ho to SL-L: limit = trigger - 5%
_pos_locks, _pos_locks_guard = {}, threading.Lock()


def _pos_lock(pid):
    with _pos_locks_guard:
        return _pos_locks.setdefault(str(pid), threading.Lock())


def _find_pos(pid):
    for p in runtime["open_positions"]:
        if str(p.get("id")) == str(pid):
            return p
    return None


def _broker_by_id(bid):
    for b in db_get("brokers", DEFAULT_BROKERS):
        if str(b.get("id")) == str(bid):
            return decrypt_broker(b)
    return None


def _poll_status(br, oid, wait, until):
    """Order ka haal har 1 sec dekho jab tak 'until' wala haal na mile ya samay khatam."""
    st = {"status": "UNKNOWN", "filled": 0, "avg": 0.0, "reason": ""}
    t_end = time.time() + wait
    while True:
        try:
            st = UniversalBrokerEngine.order_status(br, oid)
        except Exception as e:
            st = {"status": "UNKNOWN", "filled": 0, "avg": 0.0, "reason": type(e).__name__}
        if st["status"] in until or time.time() >= t_end:
            return st
        time.sleep(1.0)


def _sl_place_net(p, trig):
    """Kotak par SELL SL-M lagao; reject ho to SL-L (trigger + limit). Lock ke bina — sirf network."""
    out, msgs = [], []
    trig = tick_round(trig)
    for o in p.get("live_orders") or []:
        q = int(o.get("filled") or 0)
        br = _broker_by_id(o.get("bid"))
        if q <= 0 or not br:
            continue
        typ = "SL-M" if p.get("sl_pref") != "SL-L" else "SL-L"
        res = None
        if typ == "SL-M":
            res = UniversalBrokerEngine.place_live_order(br, p["symbol"], "SELL", q, 0, product=pos_product(p), order_type="SL-M", trigger=trig)
            if not _order_ok(res):
                msgs.append(f"SL-M nahi laga ({res.get('msg')}) — SL-L try")
                typ = "SL-L"
        if typ == "SL-L":
            lim = tick_round(trig * (1 - SL_LIMIT_BUF_PCT / 100.0))
            res = UniversalBrokerEngine.place_live_order(br, p["symbol"], "SELL", q, lim, product=pos_product(p), order_type="SL", trigger=trig)
        if _order_ok(res):
            out.append({"bid": o.get("bid"), "oid": res.get("order_id"), "trig": trig, "type": typ, "qty": q, "at": time.time()})
        else:
            msgs.append(f"{o.get('name')}: SL nahi laga ({(res or {}).get('msg')})")
    return out, msgs


def _sl_cancel_net(p):
    """Kotak ke SL order hatao. ('OK', 0) = sab cancel pakka · ('SOLD', avg) = SL pehle hi bik gaya · ('UNSURE', msg)."""
    sold_q, sold_cost = 0, 0.0
    for so in p.get("sl_orders") or []:
        br = _broker_by_id(so.get("bid"))
        if not br:
            return "UNSURE", "broker nahi mila"
        st = UniversalBrokerEngine.order_status(br, so.get("oid"))
        if st["status"] in ("OPEN", "TRIGGER_PENDING", "UNKNOWN"):
            UniversalBrokerEngine.cancel_order(br, so.get("oid"))
            st = _poll_status(br, so.get("oid"), 3.0, ("CANCELLED", "COMPLETE", "REJECTED"))
        if st["status"] == "COMPLETE":
            sold_q += int(st["filled"] or so.get("qty") or 0)
            sold_cost += float(st["avg"] or so.get("trig") or 0) * int(st["filled"] or so.get("qty") or 0)
        elif st["status"] not in ("CANCELLED", "REJECTED"):
            return "UNSURE", f"SL order {so.get('oid')} ka haal {st['status']}"
    if sold_q:
        return "SOLD", round(sold_cost / sold_q, 2)
    return "OK", 0


def _finalize_exit_locked(p, price, reason, closed=None):
    """Position band likho (P&L, kharcha, ledger) — SELL bheje bina (Kotak par pehle hi bik chuka)."""
    p["ltp"] = float(price or p.get("ltp") or 0)
    p["pnl"] = round((p["ltp"] - _entry_px(p)) * int(p["qty"]), 2)
    p["exit_price"], p["exit_time"], p["exit_reason"] = p["ltp"], now_ist().strftime("%H:%M:%S"), reason
    _apply_charges(p)
    runtime["realized_pnl"] = round(runtime["realized_pnl"] + float(p["pnl"]), 2)
    own = closed is None
    closed = db_get("closed_trades", []) if own else closed
    closed.insert(0, p)
    if own:
        db_set("closed_trades", closed[:100])
    _ledger_add(p)
    _cooling_update(p)


def _live_after_entry_locked(p, expected):
    """LIVE entry ke baad: position 'PENDING' — asli bharav pakka hone tak exit/SL nahi. Jaanch alag thread me."""
    p["entry_state"], p["pend_ts"] = "PENDING", time.time()
    p["entry_expected"] = float(expected or p.get("entry_price") or 0)
    p["live_orders"] = [dict(o) for o in _dispatch_flags.get("orders") or []]
    threading.Thread(target=_confirm_entry, args=(p["id"],), daemon=True).start()


def _confirm_entry(pid):
    with _pos_lock(pid):
        _confirm_entry_inner(pid)


def _confirm_entry_inner(pid):
    """Guardrail: order sach me bhara? COMPLETE → asli bhav; REJECTED → position hatao; 4s me na bhare → cancel.
    (pos-lock pakad kar bulayein)"""
    with state_lock:
        p = _find_pos(pid)
        if not p:
            return
        orders = [dict(o) for o in p.get("live_orders") or []]
        expected, sym = float(p.get("entry_expected") or 0), p["symbol"]
    filled, cost, notes, unsure = 0, 0.0, [], not orders  # order ki jaankari hi nahi = pakka nahi (hatao mat)
    if not orders:
        notes.append("order ki jaankari nahi mili")
    for o in orders:
        br = _broker_by_id(o.get("bid"))
        if not br or not o.get("oid") or o.get("oid") == "KOTAK_OK":
            unsure = True
            notes.append(f"{o.get('name')}: order ID nahi mila")
            continue
        st = _poll_status(br, o["oid"], LIVE_FILL_WAIT, ("COMPLETE", "REJECTED", "CANCELLED"))
        if st["status"] not in ("COMPLETE", "REJECTED", "CANCELLED"):
            UniversalBrokerEngine.cancel_order(br, o["oid"])
            st = _poll_status(br, o["oid"], 3.0, ("CANCELLED", "COMPLETE", "REJECTED"))
            if st["status"] not in ("CANCELLED", "COMPLETE", "REJECTED"):
                unsure = True
                o["state"] = "UNKNOWN"
                notes.append(f"{o.get('name')}: haal pakka nahi ({st['status']})")
                continue
            if st["status"] == "CANCELLED":
                notes.append(f"{o.get('name')}: {int(LIVE_FILL_WAIT)}s me nahi bhara — bacha order cancel")
        if st["status"] == "REJECTED":
            notes.append(f"{o.get('name')}: REJECT — {st.get('reason') or 'wajah nahi mili'}")
        f = int(st.get("filled") or 0)
        o.update(state=st["status"], filled=f, avg=st.get("avg"))
        if f > 0:
            filled += f
            cost += f * float(st.get("avg") or expected)
    with state_lock:
        p = _find_pos(pid)
        if not p:
            return
        p["live_orders"] = orders
        if filled == 0 and unsure:
            p["pend_ts"] = time.time()
            if p.get("entry_state") == "UNCERTAIN":
                persist_engine_state_locked()
                return  # pehle hi bataya — guard har 15 sec phir dekhega
            p["entry_state"] = "UNCERTAIN"
            add_log(f"⚠️ LIVE entry {sym}: Kotak se pakka haal nahi mila ({'; '.join(notes)}). Kotak app me turant dekhein — "
                    f"app ne Kotak par SL nahi lagaya (double/ulta order se bachne ke liye).", "ERROR")
            persist_engine_state_locked()
            return
        if filled == 0:
            runtime["open_positions"].remove(p)
            runtime["last_exit_ts"] = time.time()
            add_log(f"❌ LIVE entry {sym} nahi hui — {'; '.join(notes) or 'bhara nahi'}. App ne position hata di.", "WARN")
            persist_engine_state_locked()
            return
        avg = round(cost / filled, 2)
        old = _entry_px(p) or avg
        ratio = avg / old if old else 1.0
        p["qty"], p["entry_price"] = filled, avg
        p["high_ltp"] = max(float(p.get("ltp") or avg), avg)
        p["sl_price"] = round(float(p["sl_price"]) * ratio, 2)
        p["target_price"] = round(float(p["target_price"]) * ratio, 2)
        p["entry_state"], p["fill_checked"] = "FILLED", True
        add_log(f"✅ LIVE entry pakki: {sym} x{filled} @ ₹{avg} (socha ₹{expected})" + (f" | {'; '.join(notes)}" if notes else ""), "SUCCESS")
        if unsure:
            add_log(f"⚠️ {sym}: kuch order ka haal pakka nahi — Kotak app me qty milayein.", "WARN")
        _slip_account_locked(sym, expected, avg)
        snap = dict(p)
        persist_engine_state_locked()
    _sl_apply(pid, snap, float(snap["sl_price"]))


def _sl_apply(pid, snap, trig):
    """Naya Kotak SL lagao aur position me likho (pos-lock pakad kar bulayein)."""
    if trig <= 0 or trig >= float(snap.get("ltp") or 0) * 0.998:
        return  # SL bhav LTP ke upar/barabar — app khud exit karega
    new, msgs = _sl_place_net(snap, trig)
    with state_lock:
        p = _find_pos(pid)
        if not p:
            return
        p["sl_try_ts"] = time.time()
        p["sl_tries"] = int(p.get("sl_tries", 0)) + (0 if new else 1)
        if new:
            p["sl_orders"], p["broker_sl"], p["sl_tries"] = new, tick_round(trig), 0
            add_log(f"🛡️ Kotak par SL laga: {p['symbol']} trigger ₹{tick_round(trig)} ({new[0]['type']})" + (f" | {'; '.join(msgs)}" if msgs else ""), "SUCCESS")
        else:
            add_log(f"⚠️ {p['symbol']}: Kotak par SL nahi laga ({'; '.join(msgs) or 'wajah nahi'}). App khud SL dekh raha hai — "
                    f"zaroorat ho to Kotak app me SL lagayein.", "ERROR")
        persist_engine_state_locked()


def _guard_one(pid):
    with state_lock:
        p = _find_pos(pid)
        if not p or p.get("mode") != "LIVE":
            return
        est, pend_age = p.get("entry_state"), time.time() - float(p.get("pend_ts") or 0)
    if est in ("PENDING", "UNCERTAIN"):
        # Server restart ke baad atka PENDING (20s+) ya UNCERTAIN (har 15s) — Kotak se haal phir pucho
        if (est == "PENDING" and pend_age > 20) or (est == "UNCERTAIN" and pend_age > 15):
            _confirm_entry_inner(pid)
        return
    with state_lock:
        p = _find_pos(pid)
        if not p or p.get("entry_state") != "FILLED":
            return
        snap = {k: (list(v) if isinstance(v, list) else v) for k, v in p.items()}
    sls = snap.get("sl_orders") or []
    if not sls:
        if int(snap.get("sl_tries", 0)) < 5 and time.time() - float(snap.get("sl_try_ts", 0)) > 20:
            _sl_apply(pid, snap, float(snap["sl_price"]))
        return
    # 1) Kotak ka SL laga (bik gaya) ya reject hua?
    sold_q, sold_cost, need_new, pref = 0, 0.0, False, snap.get("sl_pref")
    for so in sls:
        br = _broker_by_id(so.get("bid"))
        if not br:
            continue
        st = UniversalBrokerEngine.order_status(br, so.get("oid"))
        if st["status"] == "COMPLETE":
            q = int(st["filled"] or so.get("qty") or 0)
            sold_q += q
            sold_cost += q * float(st["avg"] or so.get("trig"))
        elif st["status"] in ("REJECTED", "CANCELLED"):
            need_new = True
            if st["status"] == "REJECTED" and so.get("type") == "SL-M":
                pref = "SL-L"  # Guardrail 1: SL-M reject → SL-L
    if sold_q:
        with state_lock:
            p = _find_pos(pid)
            if p:
                runtime["open_positions"].remove(p)
                _finalize_exit_locked(p, round(sold_cost / sold_q, 2), "KOTAK SL HIT")
                runtime["unrealized_pnl"] = round(sum(float(x.get("pnl", 0.0)) for x in runtime["open_positions"]), 2)
                add_log(f"🛡️ Kotak SL laga: {p['symbol']} @ ₹{p['exit_price']} | P&L ₹{p['pnl']}", "SUCCESS" if p["pnl"] >= 0 else "WARN")
                persist_engine_state_locked()
        return
    if need_new:
        with state_lock:
            p = _find_pos(pid)
            if p:
                p["sl_pref"], p["sl_orders"] = pref, []
                add_log(f"⚠️ {p['symbol']}: Kotak ne SL order {'reject' if pref == 'SL-L' else 'hata'} kiya — dobara laga rahe hain"
                        + (" (SL-L: trigger + limit)" if pref == "SL-L" else ""), "WARN")
                snap = dict(p)
        _sl_apply(pid, snap, float(snap["sl_price"]))
        return
    # 2) App ne SL upar khiskaya (lock/trailing) → Kotak ka SL bhi upar (cancel pakka → naya)
    want, have = tick_round(float(snap["sl_price"])), float(sls[0].get("trig") or 0)
    if want > have + max(2 * TICK, have * 0.005) and time.time() - float(sls[0].get("at") or 0) >= 5:
        res, val = _sl_cancel_net(snap)
        if res == "SOLD":
            with state_lock:
                p = _find_pos(pid)
                if p:
                    runtime["open_positions"].remove(p)
                    _finalize_exit_locked(p, val, "KOTAK SL HIT")
                    add_log(f"🛡️ Kotak SL laga: {p['symbol']} @ ₹{val} | P&L ₹{p['pnl']}", "SUCCESS" if p["pnl"] >= 0 else "WARN")
                    persist_engine_state_locked()
            return
        if res == "UNSURE":
            with state_lock:
                add_log(f"⚠️ {snap['symbol']}: purana Kotak SL hatna pakka nahi ({val}) — naya SL nahi lagaya (double SELL se bachav). Agli baar phir try.", "WARN")
            return
        with state_lock:
            p = _find_pos(pid)
            if p:
                p["sl_orders"] = []
        _sl_apply(pid, snap, want)


def live_guard_loop():
    """Har 3 sec: Kotak ke SL order ki nigrani + app ka khiskaya SL Kotak tak pahunchana."""
    while True:
        time.sleep(3.0)
        try:
            with state_lock:
                ids = [p["id"] for p in runtime["open_positions"] if p.get("mode") == "LIVE"
                       and p.get("entry_state") in ("FILLED", "PENDING", "UNCERTAIN")]
            for pid in ids:
                lk = _pos_lock(pid)
                if not lk.acquire(blocking=False):
                    continue
                try:
                    _guard_one(pid)
                finally:
                    lk.release()
        except Exception as e:
            print(f"Live guard error: {e}")


def _live_exit_prepare_locked(p, closed):
    """EXIT se pehle: Kotak ka SL hatao (Guardrail 2: double SELL nahi). Return: 'GO' / 'DONE' (SL pehle hi bika) / 'WAIT'."""
    if p.get("entry_state") in ("PENDING", "UNCERTAIN"):
        if time.time() - p.get("pend_warn_ts", 0) > 15:
            p["pend_warn_ts"] = time.time()
            add_log(f"{p['symbol']}: entry abhi pakki nahi" + (" (Kotak se haal nahi mila — Kotak app me dekhein)" if p.get("entry_state") == "UNCERTAIN"
                    else " — exit kuch second baad") + ". Bina pakki entry ke SELL nahi bhejte (ulta order ka khatra).", "WARN")
        return "WAIT"
    if not p.get("sl_orders"):
        return "GO"
    res, val = _sl_cancel_net(p)
    if res == "SOLD":
        _finalize_exit_locked(p, val, "KOTAK SL HIT", closed)
        add_log(f"🛡️ {p['symbol']}: Kotak SL pehle hi laga @ ₹{val} — dobara SELL nahi bheja.", "SUCCESS")
        return "DONE"
    if res == "UNSURE":
        add_log(f"⚠️ {p['symbol']}: Kotak SL order hatna pakka nahi ({val}) — double SELL se bachne ke liye exit roka, 10s baad phir.", "ERROR")
        return "WAIT"
    p["sl_orders"] = []
    return "GO"


def _live_exit_verify_locked(p):
    """SELL (limit) bhejne ke baad: sach me bika? LIVE_FILL_WAIT sec tak dekho.
    COMPLETE → True (asli bhav se P&L). REJECT/CANCEL → False (dobara try). Na bika → cancel; kuch bika ho to qty ghatao, False.
    Haal pata hi na chale → True (position band maani, par Kotak app dekhne ki chetavni)."""
    for o in _dispatch_flags.get("orders") or []:
        br = _broker_by_id(o.get("bid"))
        if not br or not o.get("oid"):
            continue
        st = _poll_status(br, o["oid"], LIVE_FILL_WAIT, ("COMPLETE", "REJECTED", "CANCELLED"))
        if st["status"] not in ("COMPLETE", "REJECTED", "CANCELLED"):
            UniversalBrokerEngine.cancel_order(br, o["oid"])
            st = _poll_status(br, o["oid"], 3.0, ("CANCELLED", "COMPLETE", "REJECTED"))
            if st["status"] not in ("CANCELLED", "COMPLETE", "REJECTED"):
                add_log(f"⚠️ {p['symbol']} EXIT order ka haal pakka nahi ({st['status']}) — Kotak app me position turant dekhein.", "ERROR")
                continue
        if st["status"] == "COMPLETE":
            if st.get("avg"):
                p["ltp"] = float(st["avg"])
                p["pnl"] = round((p["ltp"] - _entry_px(p)) * int(p["qty"]), 2)
            continue
        f = int(st.get("filled") or 0)
        if st["status"] == "REJECTED":
            add_log(f"❌ {p['symbol']} EXIT order Kotak ne REJECT kiya: {st.get('reason') or ''}", "ERROR")
        else:
            p["exit_unfilled"] = True   # reject nahi — bas bhav bhaag gaya; ye "3 baar fail" me nahi gina jata
            add_log(f"⏳ {p['symbol']} EXIT limit {int(LIVE_FILL_WAIT)} sec me {'poora ' if not f else ''}nahi bika — cancel, naye bhav par dobara.", "WARN")
        if 0 < f < int(p["qty"]):
            # thoda bika: wo hissa book karo, bacha qty khula
            avg = float(st.get("avg") or p["ltp"])
            part = round((avg - _entry_px(p)) * f, 2)
            runtime["realized_pnl"] = round(runtime["realized_pnl"] + part, 2)
            p["qty"] = int(p["qty"]) - f
            for lo in p.get("live_orders") or []:
                if int(lo.get("filled") or 0) >= f:
                    lo["filled"] = int(lo["filled"]) - f
                    break
            add_log(f"✂️ {p['symbol']}: {f} qty @ ₹{avg} bik gaya (₹{part}), {p['qty']} qty abhi khula.", "WARN")
        return False
    return True


def _entry_px(p):
    """Position ka kharid bhav (purane record me 'entry', naye me 'entry_price')."""
    try:
        return float(p.get("entry_price") or p.get("entry") or 0)
    except (TypeError, ValueError):
        return 0.0


def _apply_charges(p):
    """Andaza kharcha (brokerage + STT + exchange + GST + stamp) — P&L asli jaisa dikhe. Ek hi baar ghatao."""
    if p.get("charges") is not None:
        return
    try:
        s = db_get("settings", DEFAULT_SETTINGS)
        qty = int(p.get("qty", 0))
        buy = _entry_px(p) * qty
        sell = float(p.get("ltp", 0)) * qty
        # Brokerage product ke hisaab se: Intraday (MIS) aur Overnight (NRML) alag (Kotak: MIS 0, NRML ~20)
        per = s.get("brokerage_mis", 0.0) if pos_product(p) == "MIS" else s.get("brokerage_nrml", 20.0)
        brok = 2 * float(per)
        exch = 0.0004 * (buy + sell)
        c = brok + 0.0015 * sell + exch + 0.18 * (brok + exch) + 0.00003 * buy
        p["gross_pnl"] = round(float(p.get("pnl", 0)), 2)
        p["charges"] = round(c, 2)
        p["pnl"] = round(p["gross_pnl"] - p["charges"], 2)
    except Exception:
        p["charges"] = 0.0


LEDGER_MAX = 1500


def _ledger_add(p):
    """Har band trade ki pakki entry (Reset Day se nahi mitti) — Reports: Ledger, Realised P&L, Tax P&L."""
    try:
        t = now_ist()
        p.setdefault("exit_date", t.strftime("%Y-%m-%d"))
        row = {"d": p["exit_date"], "t": p.get("exit_time") or t.strftime("%H:%M:%S"),
               "sym": p.get("symbol"), "side": p.get("side"), "mode": p.get("mode", "PAPER"),
               "prod": pos_product(p), "qty": int(p.get("qty", 0)), "en": _entry_px(p),
               "ex": float(p.get("exit_price", p.get("ltp", 0)) or 0), "g": float(p.get("gross_pnl", p.get("pnl", 0))),
               "c": float(p.get("charges", 0) or 0), "n": float(p.get("pnl", 0)),
               "why": str(p.get("exit_reason", ""))[:40], "st": str(p.get("strategy", ""))[:30]}
        led = db_get("trade_ledger", None) or []
        led.insert(0, row)
        db_set("trade_ledger", led[:LEDGER_MAX])
    except Exception as e:
        print(f"Ledger error: {e}")


_TG_SENT = []   # 📨 Telegram: 1 minute me max 20 sandesh
TG_GUARD = {"ok": None, "why": "abhi jaancha nahi", "at": 0.0, "bot": ""}
_TG_SECRET_RE = re.compile(r"\d{6,12}:[A-Za-z0-9_-]{25,}|(?i:(pin|password|passwd|api[_ -]?key|secret|token|mpin|totp)\s*[:=]\s*\S+)")


def tg_guard_check():
    """🛡️ Telegram Guard: (1) token asli/chalu? (getMe) (2) Chat ID aapki PRIVATE chat hai? (group/channel me trade dikhte — mana)
    Gadbad ho to alert apne aap band (ok=False) + log. App Telegram se kuch PADHTA nahi — sirf bhejta hai."""
    tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(), os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not tok or not chat:
        TG_GUARD.update(ok=None, why="Render par TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID set nahi", at=time.time())
        return TG_GUARD
    ok, why, bot = False, "", ""
    try:
        r = requests.get(f"https://api.telegram.org/bot{tok}/getMe", timeout=8)
        if r.status_code != 200 or not (r.json() or {}).get("ok"):
            why = "token galat / band (BotFather me /revoke hua?) — naya token Render me daalein"
        else:
            bot = "@" + str(((r.json() or {}).get("result") or {}).get("username", ""))
            c = requests.get(f"https://api.telegram.org/bot{tok}/getChat", params={"chat_id": chat}, timeout=8)
            cj = (c.json() or {}) if c.status_code == 200 else {}
            typ = str((cj.get("result") or {}).get("type", ""))
            if not cj.get("ok"):
                why = "Chat ID galat ya bot ko START nahi kiya — apne bot par START dabakar 'hi' bhejein"
            elif typ != "private":
                why = f"Chat ID ek {typ} hai (private nahi) — wahan doosre log trade dekh lete; sirf apni chat ka ID daalein"
            else:
                ok, why = True, f"{bot} theek, sirf aapki private chat"
    except Exception as e:
        why = f"Telegram tak pahunch nahi ({type(e).__name__}) — baad me phir jaanch"
        ok = None   # net ki dikkat = band nahi karte, agli baar phir jaanch
    prev = TG_GUARD.get("ok")
    TG_GUARD.update(ok=ok, why=why, at=time.time(), bot=bot)
    if ok is False and prev is not False:
        with state_lock:
            add_log(f"🛡️ Telegram Guard: alert band kiye — {why}", "WARN")
    return TG_GUARD


def tg_alert(text):
    """📨 Owner ke Telegram par chhota sandesh (alag thread — engine nahi rukta). Koi PIN/key/Demat detail nahi bhejte."""
    try:
        s = db_get("settings", DEFAULT_SETTINGS)
        if not s.get("tg_alerts_on", True):
            return
        tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(), os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        if not tok or not chat:
            return
        now = time.time()
        _TG_SENT[:] = [t for t in _TG_SENT if now - t < 60]
        if len(_TG_SENT) >= 20:
            return
        _TG_SENT.append(now)

        def _go():
            try:
                if time.time() - TG_GUARD["at"] > 6 * 3600 or TG_GUARD["ok"] is None:
                    tg_guard_check()   # har 6 ghante (aur shuru me) pehredaar jaanch
                if TG_GUARD["ok"] is False:
                    return
                msg = _TG_SECRET_RE.sub("[chhupaya]", str(text))[:900]   # galti se bhi koi token/PIN na jaye
                requests.post(f"https://api.telegram.org/bot{tok}/sendMessage", json={"chat_id": chat, "text": msg}, timeout=8)
            except Exception:
                pass
        threading.Thread(target=_go, daemon=True).start()
    except Exception:
        pass


def _tg_entry(p, kind="ENTRY"):
    w = str(p.get("why", "")).split(" | ")
    tg_alert(f"{'🟢' if p.get('side') == 'CALL' else '🔴'} {kind} {p.get('mode', '')} — {p.get('symbol')} × {p.get('qty')} @ ₹{p.get('entry_price')}\n"
             f"SL ₹{p.get('sl_price')} | Target ₹{p.get('target_price')}\n"
             f"Kyon: {' | '.join(x for x in w[:2])[:300]}")


def _close_position(p, mode, brokers, reason, closed):
    if mode == "LIVE" and p.get("contract"):
        info = live_contract(p["symbol"])
        if not info or info["ts"] != p["contract"]:
            p["exit_price"], p["exit_time"] = p["ltp"], now_ist().strftime("%H:%M:%S")
            p["exit_reason"] = "CONTRACT MISMATCH - BROKER APP SE EXIT KAREIN"
            _apply_charges(p)
            runtime["realized_pnl"] = round(runtime["realized_pnl"] + float(p["pnl"]), 2)
            closed.insert(0, p)
            _ledger_add(p)
            add_log(f"⚠️ {p['symbol']} ({p['contract']}): contract match nahi hua, SELL nahi bheja. Broker app se exit karein!", "ERROR")
            return True
    lk = None
    if mode == "LIVE":
        lk = _pos_lock(p.get("id"))
        if not lk.acquire(blocking=False):
            p["exit_failed_ts"] = time.time()  # Kotak SL ka kaam chal raha hai — agle round me
            return False
    try:
        return _close_position_inner(p, mode, brokers, reason, closed)
    finally:
        if lk:
            lk.release()


def _close_position_inner(p, mode, brokers, reason, closed):
    if mode == "LIVE":
        step = _live_exit_prepare_locked(p, closed)
        if step == "DONE":
            return True
        if step == "WAIT":
            p["exit_failed_ts"] = time.time()
            return False
    p.pop("exit_unfilled", None)
    tag, ok = dispatch_order(mode, brokers, p["symbol"], "SELL", p["qty"], p["ltp"], product=pos_product(p))
    if mode == "LIVE" and ok and not _live_exit_verify_locked(p):
        ok = False
        if p.get("entry_state") == "FILLED" and not p.get("sl_orders"):
            p["sl_try_ts"] = 0  # exit reject hua — guard 3 sec me Kotak SL wapas lagayega
    if mode == "LIVE" and not ok:
        p["exit_failed_ts"] = time.time()
        if p.pop("exit_unfilled", False):
            # na bika (bhav tez gira) — position Kotak par abhi khuli hai; band maan lena sabse khatarnak. 10s baad naye bhav par phir.
            add_log(f"EXIT {p['symbol']} ({reason}) — limit par nahi bika, 10s baad naye bhav par phir.", "WARN")
            return False
        p["exit_fail_count"] = int(p.get("exit_fail_count", 0)) + 1
        give_up = _dispatch_flags.get("uncertain") or p["exit_fail_count"] >= 3
        if not give_up:
            add_log(f"EXIT FAILED {p['symbol']} ({reason}) — 10s baad dobara try ({p['exit_fail_count']}/3).", "ERROR")
            return False
        reason = "EXIT UNCERTAIN - BROKER APP CHECK KAREIN" if _dispatch_flags.get("uncertain") else "EXIT FAILED 3x - MANUAL EXIT KAREIN"
        add_log(f"⚠️ {p['symbol']}: {reason}. Auto-retry band kiya (double SELL se bachne ke liye).", "ERROR")
    p["exit_price"] = p["ltp"]
    p["exit_time"] = now_ist().strftime("%H:%M:%S")
    p["exit_reason"] = reason
    _apply_charges(p)
    runtime["realized_pnl"] = round(runtime["realized_pnl"] + float(p["pnl"]), 2)
    closed.insert(0, p)
    _ledger_add(p)
    _cooling_update(p)
    pn = float(p.get("pnl") or 0)
    tg_alert(f"{'✅' if pn >= 0 else '❌'} EXIT {p.get('mode', '')} — {p.get('symbol')} × {p.get('qty')} @ ₹{p.get('exit_price')} (entry ₹{p.get('entry_price')})\n"
             f"P&L ₹{round(pn, 2)} | Wajah: {reason}\nAaj ka kul (band trade): ₹{runtime.get('realized_pnl')}")
    return True


COOL_MIN_LOSS = 0.1   # 🧊 sirf itna (din ki Max Loss ka hissa) ya bada nuksaan lagatar-nuksaan me gina jaye


def _cool_counts(p, s):
    """⚡ Turant-kaatne ke chhote nuksaan (lete hi kaat diye, ~₹100) cooling-off ki ginti me nahi — warna 2 chhote 'scratch'
    exit ke baad 45 min Auto band ho jaata (kadai). Asli (Max Loss ka 10%+) nuksaan hi gine."""
    ml = abs(float(s.get("daily_max_loss", 500) or 500))
    return float(p.get("pnl", 0)) <= -COOL_MIN_LOSS * ml


def _cooling_update(p):
    """Lagatar Stop-Loss (Auto trades) ke baad kuch der Auto rok — revenge/kharab bazaar se bachav."""
    if p.get("strategy") == "Manual Order":
        return
    runtime["last_exit_ts"] = time.time()
    s = eff_settings(db_get("settings", DEFAULT_SETTINGS))
    if float(p.get("pnl", 0)) < 0 and _cool_counts(p, s):
        runtime["sl_streak"] = int(runtime.get("sl_streak", 0)) + 1
        if runtime["sl_streak"] >= int(s.get("cool_losses", 2)):
            mins = int(s.get("cool_minutes", 45))
            runtime["cool_until"] = time.time() + mins * 60
            runtime["sl_streak"] = 0
            add_log(f"🧊 Cooling-off: lagatar {s.get('cool_losses', 2)} nuksaan wale trade — Auto {mins} min ke liye nayi entry nahi lega.", "WARN")
    elif float(p.get("pnl", 0)) >= 0:
        # sirf munafe wala trade ginti mitaye. Chhota turant-kata nuksaan na gina jaye, na ginti mitaye
        # (warna bada nuksaan → chhota → bada nuksaan par cooling kabhi nahi lagti)
        runtime["sl_streak"] = 0


def close_all_locked(mode, brokers, reason, keep_overnight=False):
    closed = db_get("closed_trades", [])
    remaining = []
    for p in runtime["open_positions"]:
        if keep_overnight and pos_hold(p) == "OVERNIGHT":
            remaining.append(p)
            continue
        if not _close_position(p, p.get("mode", mode), brokers, reason, closed):
            remaining.append(p)
    db_set("closed_trades", closed[:100])
    runtime["open_positions"] = remaining
    runtime["unrealized_pnl"] = round(sum(float(x.get("pnl", 0.0)) for x in remaining), 2)
    left = [x for x in remaining if not (keep_overnight and pos_hold(x) == "OVERNIGHT")]
    # 🔁 Kill-Switch / Target / Profit Run ke baad koi exit na hua (limit na bika / reject) — engine har 10 sec phir koshish kare
    runtime["close_all_pending"] = {"reason": reason, "keep": bool(keep_overnight), "ts": time.time()} if left else None
    persist_engine_state_locked()
    return len(remaining) == 0


PALTAV_MIN_PEAK = 8.0     # trade kam se kam itna % munafa dekh chuka ho
PALTAV_IDX_PULL = 0.15    # index apni sabse achhi jagah se itna % ulta aaya
PALTAV_GIVEBACK = 0.35    # option apne sabse ooche munafe ka itna hissa wapas de chuka
ST_EXT_MIN = 5.0          # 🚀 target aage badhe to kam se kam itna % aage
ST_LOCK = 0.7             # 🚀 target aage badhte waqt munafe ka itna hissa pakka (SL upar) — tezi me thoda gap
ST_DIP_OK = 0.06          # 🌊 index apne high se itna % tak neeche = "thoda neeche, wapas jaane ki ummeed"
ST_PULL_WEAK = 0.10       # 💰 tezi khatam: index high se itna % palta = palatne ka sanket (aam 0.15)
ST_GIVE_WEAK = 0.25       # 💰 tezi khatam: munafa itna hissa ghata = sanket (aam 0.35)
ST_NEAR_BEST = 0.03       # 🚀 index apni sabse achhi jagah ke itne % paas = chaal abhi jaari
ST_SMALL_PEAK = 3.0       # 💰 chhota munafa: trade kam se kam itna % upar gaya ho
ST_SMALL_PROFIT = 1.5     # 💰 aur abhi itna % munafe me ho (kharcha nikal kar bhi plus)
ST_BOUNCE = 0.02          # 🪃 index apne sabse bure star se itna % laut aaya = waapsi
UM_MIN_PEAK = 5.0         # 🎚️ munafa itna % dekh chuka ho tab "ummeed" niyam (chhoti halchal par nahi)
UM_MIN_BOOK = 1.5         # 🎚️ ummeed khatam → abhi ka munafa itna % ho to wahin book (kharcha nikal kar plus)
UM_KEEP = {0: 0.75, 1: 0.75, 2: 0.7, 3: 0.7}   # 🎚️ munafe me ummeed (0-3 sanket) → itna munafa pakka (kam se kam 70%)
UM_LOSS_CAP = {0: 0.2, 1: 0.2, 2: 0.35, 3: 0.5}  # 🎚️ nuksaan me ummeed → din ki Max Loss ka itna % par kato (0 = turant, upar alag)
DAY_LOSS_CAP_PCT = 8.0    # 🛡️ din ki Max Loss capital ke itne % se zyada nahi (Risk Agent; aapki likhi seema upar ki had)
UM_LOSS_MAX = 0.5         # 🎚️ har haal me ek trade Max Loss ke 50% par kat jaye (recovery ki seema bache)
UM_NEAR_ENTRY = 0.03      # 🎚️ index entry se itna % ke andar = abhi saaf khilaaf nahi
UM_FAST_WIN = 300         # ⚡ turant-kaatna: entry ke pehle itne second tak (option ke har-second bhav se; % / second = _fast_cut_params)
UM_FAST_LOW = 0.003       # ⚡ turant-kaatna: option apne entry-ke-baad wale low ke itne % paas (laut nahi raha)
UM_FAST_CONF = 80         # ⚡ turant-kaatna: Analyst itna % ya zyada saath ho tabhi "ummeed" (50-79% par trade lete hi palta = galat)
LC_IDX_CONFIRM = 0.02     # 🧯 index bhi entry se itna % khilaaf (sirf option ka uchhal/spread nahi, asli chaal)


def _exit_rules(p, s, trend_now, eff_tsl, now, open_ids, get_dec, log, idx_px=None, regime=None):
    """Khule trade par SL/Lock/Trail/Smart exit/Target/Profit Run ke niyam — exit ki wajah (ya None).
    Asli PAPER/LIVE (monitor_positions_locked) aur GIFT Lab dono yahi ek function chalate hain."""
    entry = float(p["entry_price"])
    profit_pct = ((p["ltp"] - entry) / entry) * 100.0
    peak_pct = ((float(p["high_ltp"]) - entry) / entry) * 100.0  # trade me ab tak ka sabse ooncha munafa %

    def _lock(px, tier, msg):
        px = round(px, 2)
        if px > float(p["sl_price"]):
            p["sl_price"] = px
            if p.get("lock_tier") != tier:
                p["lock_tier"] = tier
                log(f"{msg}: {p['symbol']} SL -> Rs.{px} (ab tak sabse upar +{round(peak_pct, 1)}%)", "SUCCESS")

    # 2a) Index ki nigrani: entry, sabse achha, sabse bura star (Paltav / Loss-cut / Smart Target / waapsi)
    parts = str(p.get("symbol", "")).split()
    is_ce = len(parts) == 3 and parts[2] == "CE"
    if idx_px and len(parts) == 3:
        p.setdefault("idx0", float(idx_px))   # entry ke waqt index (pehli nigrani)
        w = p.get("idx_worst")
        p["idx_worst"] = float(idx_px) if w is None else (min(float(w), float(idx_px)) if is_ce else max(float(w), float(idx_px)))
        b = p.get("idx_best")
        p["idx_best"] = float(idx_px) if b is None else (max(float(b), float(idx_px)) if is_ce else min(float(b), float(idx_px)))
    smart_t = s.get("smart_target_on", True) and p.get("strategy") != "Manual Order" and len(parts) == 3
    # 🪃 Waapsi: index apne bure star se laut raha + Analyst abhi bhi trade ki disha me → jaldi-exit (SL paas / Loss-cut) nahi. Asli SL wahi.
    bounce = None
    if smart_t and idx_px and p.get("idx_worst"):
        up = (float(idx_px) - float(p["idx_worst"])) / float(p["idx_worst"]) * 100 * (1 if is_ce else -1)
        d0 = get_dec(parts[0])
        if up >= ST_BOUNCE and d0["dir"] == ("BULL" if is_ce else "BEAR") and d0["conf"] >= 50:
            bounce = f"{parts[0]} neeche se {round(up, 2)}% laut aaya, Analyst {d0['dir']} {d0['conf']}%"
    # 🎚️ UMMEED (0-3): munafe me — Analyst saath 60%+ / index apne high ke paas / bazaar TREND
    dd = get_dec(parts[0]) if len(parts) == 3 else {"dir": "WAIT", "conf": 0}
    same = dd["dir"] == ("BULL" if is_ce else "BEAR") and dd["conf"] >= 60
    um_profit = smart_t and peak_pct >= UM_MIN_PEAK and profit_pct > 0
    hp = []
    if um_profit:
        if same:
            hp.append(f"Analyst {dd['dir']} {dd['conf']}%")
        if idx_px and p.get("idx_best") and abs(float(idx_px) - float(p["idx_best"])) / float(idx_px) * 100 <= ST_DIP_OK:
            hp.append(f"{parts[0]} high ke paas")
        if trend_now:
            hp.append("TREND")
    strong = len(hp) >= 2

    if s.get("breakeven_lock", True):
        # 1) +5% aate hi SL entry ke upar — ab ye trade nuksaan me band nahi hoga (LIVE me gap/slippage chhod kar)
        if peak_pct >= 5.0:
            _lock(entry * 1.005, "BE", "🔒 NO-LOSS LOCK")
        # 2) 🎚️ Ummeed niyam: munafe me ummeed 2-3 → 70% pakka (girawat ke liye jagah), 1 → 75% pakka; 0 aur munafa 1.5%+ → neeche wahin book
        if um_profit:
            keep = UM_KEEP[len(hp)]
            _lock(entry + (float(p["high_ltp"]) - entry) * keep, f"U{int(keep * 100)}",
                  f"🎚️ Ummeed {len(hp)}/3 ({', '.join(hp) or 'koi sanket nahi'}) — {int(keep * 100)}% munafa pakka")
        # 2b) Munafa badha to uska hissa pakka: 8%+ par 50%, 15%+ par 60%, target ke paas 70% (Smart Target MANUAL)
        elif peak_pct >= 8.0:
            keep = 0.5 if peak_pct < 15 else (0.6 if peak_pct < max(15.0, (float(p["target_price"]) / entry - 1) * 100 * 0.9) else 0.7)
            if not trend_now:
                keep = max(keep, 0.75)  # bazaar TREND me nahi — munafa palatne ka khatra, zyada bachao
            _lock(entry * (1 + peak_pct * keep / 100.0), f"K{int(keep * 100)}",
                  f"💰 PROFIT LOCK {int(keep * 100)}% munafa pakka")

    # 2b) 🧠 Smart exit: signal ulta ho gaya / der tak nuksaan + bazaar TREND nahi → SL paas (jaldi bahar)
    if s.get("smart_exit_on", True) and p.get("strategy") != "Manual Order" and len(parts) == 3:
        dec = get_dec(parts[0])
        against = dec["dir"] == ("BEAR" if parts[2] == "CE" else "BULL") and dec["conf"] >= 40
        age = now - float(p.get("open_ts") or now)
        if against and profit_pct > 2:
            _lock(entry + (p["ltp"] - entry) * 0.8, "SX", f"🧠 Analyst ulta ({dec['dir']} {dec['conf']}%) — 80% munafa pakka")
        elif against:
            _lock(p["ltp"] * 0.985, "SXL", f"🧠 Analyst ulta ({dec['dir']} {dec['conf']}%) — waapsi ki ummeed kam, SL paas (jaldi exit)")
        elif profit_pct <= -3 and age >= 1200 and not trend_now:
            if bounce:
                if p.get("bounce_log") != "STALE":
                    p["bounce_log"] = "STALE"
                    log(f"🪃 {p['symbol']}: {bounce} — abhi SL paas nahi kiya (laut-ne ka mauka). Asli SL ₹{p['sl_price']} wahi.", "INFO")
            else:
                _lock(p["ltp"] * 0.985, "STALE", "⏳ 20 min se nuksaan me aur bazaar TREND nahi — SL paas (jaldi exit)")

    # 3) Trailing SL sirf munafe me chalu (pehle entry se hi lagta tha — SL aadha ho jata tha)
    if peak_pct >= max(5.0, eff_tsl) and not um_profit:   # Ummeed niyam me trailing = upar wala "pakka %" lock
        trail_pct = 2.5 if peak_pct >= 15.0 else eff_tsl
        tsl = round(float(p["high_ltp"]) * (1.0 - trail_pct / 100.0), 2)
        if tsl > float(p["sl_price"]):
            p["sl_price"] = tsl

    # 4) 💰 Paltav-Exit: munafa aaya aur bazaar palatne ke 2+ sanket → wahin book (SL tak wapas aane ka intezaar nahi)
    #     Smart Target ON: chhota munafa (3%+ dekha, abhi 1.5%+) bhi — "aage chance nahi to chhota hi sahi"
    paltav = None
    pk_min, pf_min = (ST_SMALL_PEAK, ST_SMALL_PROFIT) if smart_t else (PALTAV_MIN_PEAK, 1.0)
    if s.get("profit_guard_on", True) and p.get("strategy") != "Manual Order" and len(parts) == 3 \
            and peak_pct >= pk_min and profit_pct > pf_min:
        signs = []
        dec = get_dec(parts[0])
        if dec["dir"] == ("BEAR" if is_ce else "BULL") and dec["conf"] >= 40:
            signs.append(f"Analyst ulta {dec['conf']}%")
        if idx_px and p.get("idx_best"):
            pull = (float(p["idx_best"]) - float(idx_px)) / float(p["idx_best"]) * 100 * (1 if is_ce else -1)
            if pull >= (ST_PULL_WEAK if smart_t and not strong else PALTAV_IDX_PULL):
                signs.append(f"{parts[0]} {round(pull, 2)}% palta")
        if peak_pct - profit_pct >= (ST_GIVE_WEAK if smart_t and not strong else PALTAV_GIVEBACK) * peak_pct:
            signs.append(f"munafa +{round(peak_pct, 1)}% se +{round(profit_pct, 1)}%")
        if len(signs) >= 2:
            paltav = "PALTAV EXIT (MUNAFA BOOK)" if peak_pct >= PALTAV_MIN_PEAK else "CHHOTA MUNAFA BOOK (AAGE CHANCE NAHI)"
            log(f"💰 Paltav-Exit {p['symbol']}: {', '.join(signs)} — bazaar palat raha, +{round(profit_pct, 1)}% par munafa book.", "SUCCESS")

    # 5) 🎚️ Ummeed niyam — munafe me ummeed 0: jo munafa hai wahin book (girawat ka intezaar nahi)
    um_book = None
    if um_profit and not hp and profit_pct >= UM_MIN_BOOK:
        um_book = "MUNAFA BOOK (UMMEED KHATAM)"
        log(f"🎚️ {p['symbol']}: munafe me ummeed 0/3 (Analyst saath nahi, {parts[0]} high se door, TREND nahi) — +{round(profit_pct, 1)}% par wahin book "
            f"(sabse upar +{round(peak_pct, 1)}% tha).", "SUCCESS")

    # 6) 🧯 Ummeed niyam — nuksaan me: ummeed (Analyst saath 60%+ / index low se laut raha / index entry ke paas) ke hisaab se
    #     din ki Max Loss ka 20% (0-1 ummeed) / 35% (2) / 50% (3) par kato; har haal me 50%. "Lete hi galat" → turant (⚡ niyam neeche).
    #     Seema par katna: index khilaaf ho YA option apne low par (asli girawat) — sirf spread/uchhal par nahi.
    losscut = None
    lo = p.get("low_ltp")
    p["low_ltp"] = float(p["ltp"]) if lo is None else min(float(lo), float(p["ltp"]))
    if s.get("loss_cut_on", True) and p.get("strategy") != "Manual Order" and len(parts) == 3 and profit_pct < 0 \
            and p["ltp"] > float(p["sl_price"]):
        ml = abs(float(s.get("daily_max_loss", 500) or 500))
        loss_r = (entry - float(p["ltp"])) * int(p.get("qty") or 0) + RISK_CHARGES
        adv = (float(p["idx0"]) - float(idx_px)) / float(p["idx0"]) * 100 * (1 if is_ce else -1) if (idx_px and p.get("idx0")) else 0.0
        hl = []
        if same:
            hl.append(f"Analyst {dd['dir']} {dd['conf']}%")
        if idx_px and p.get("idx_worst"):
            up = (float(idx_px) - float(p["idx_worst"])) / float(p["idx_worst"]) * 100 * (1 if is_ce else -1)
            if up >= ST_BOUNCE:
                hl.append(f"{parts[0]} low se {round(up, 2)}% laut raha")
        age = now - float(p.get("open_ts") or now)
        if adv < UM_NEAR_ENTRY and age > UM_FAST_WIN:   # pehle 5 min me "entry ke paas" ko ummeed nahi maante (index chaal abhi shuru hi hui)
            hl.append(f"{parts[0]} entry ke paas ({round(adv, 2)}%)")
        n = len(hl)
        cap = min(UM_LOSS_CAP[n], UM_LOSS_MAX) * ml
        at_low = float(p["ltp"]) <= p["low_ltp"] * (1 + UM_FAST_LOW)
        # ⚡ Lete hi galat: pehle 5 min me "entry ke paas" ummeed nahi ginte (23 Dec isi chhed se ₹612 SL tak gaya).
        #    Ummeed sirf: Analyst 80%+ saath, ya index sach me low se laut raha. Option ka bhav (har second) apne low par + niyam ka % nuksaan → turant.
        if not p.get("fc"):
            fp, fs, fw = _fast_cut_params(s, entry, regime or ("TREND" if trend_now else "MIXED"))
            p["fc"] = {"pct": fp, "sec": fs, "why": fw}   # trade ke shuru me tay — beech me nahi badalta
        fc = p["fc"]
        fast_hope = [h for h in hl if "laut raha" in h] + ([f"Analyst {dd['dir']} {dd['conf']}%"] if same and dd["conf"] >= UM_FAST_CONF else [])
        if float(fc["sec"]) <= age <= UM_FAST_WIN and not fast_hope and -profit_pct >= float(fc["pct"]) \
                and at_low and adv >= 0:
            losscut = "TURANT KATA (UMMEED NAHI)"
            log(f"🧯 {p['symbol']}: lete hi galat — {int(age)} sec me {round(profit_pct, 1)}%, option apne low par, {parts[0]} saath nahi "
                f"(Analyst {dd['dir']} {dd['conf']}%) — ~₹{round(loss_r)} par turant bahar (SL tak jaata to ~₹"
                f"{round((entry - float(p['sl_price'])) * int(p.get('qty') or 0) + RISK_CHARGES)}) [niyam {fc['pct']}% / {fc['sec']} sec — {fc['why']}].", "WARN")
        elif n == 0 and age > UM_FAST_WIN and -profit_pct >= float(fc["pct"]):
            losscut = "TURANT KATA (UMMEED NAHI)"
            log(f"🧯 {p['symbol']}: ummeed 0/3 ({parts[0]} entry se {round(adv, 2)}% khilaaf, Analyst saath nahi) — "
                f"{round(profit_pct, 1)}% (~₹{round(loss_r)}) par turant bahar.", "WARN")
        elif (loss_r >= cap and (adv >= LC_IDX_CONFIRM or at_low)) or loss_r >= UM_LOSS_MAX * ml:
            # index na hila ho (ya feed der se) to bhi option apne low par = asli girawat → seema par kato (23 Dec ka chhed band)
            pc = int(round(min(UM_LOSS_CAP[n], UM_LOSS_MAX) * 100)) if loss_r < UM_LOSS_MAX * ml else int(UM_LOSS_MAX * 100)
            losscut = f"NUKSAAN SEEMA {pc}% (UMMEED {n}/3)"
            saved = round((float(p["ltp"]) - float(p["sl_price"])) * int(p.get("qty") or 0))
            log(f"🧯 {p['symbol']}: nuksaan ~₹{round(loss_r)} = din ki Max Loss ₹{int(ml)} ka {pc}% — ummeed {n}/3 ({', '.join(hl) or 'koi nahi'}) — bahar. "
                f"SL tak jaata to ~₹{saved} aur jaata; recovery ke liye seema bachi.", "WARN")

    reason = None
    if p.get("pyr_parent") and str(p["pyr_parent"]) not in open_ids:
        reason = "PYRAMID: MOOL TRADE BAND"
    elif paltav:
        reason = paltav
    elif um_book:
        reason = um_book
    elif losscut:
        reason = losscut
    elif p["ltp"] <= float(p["sl_price"]):
        reason = "PROFIT LOCK SL HIT" if float(p["sl_price"]) >= entry else "STOP-LOSS HIT"
    elif p["ltp"] >= float(p["target_price"]) and smart_t:
        # 🚀 Smart Target: chaal jaari (2+ sanket) → target aage + 70% munafa pakka; nahi to yahin book
        go, d1 = [], get_dec(parts[0])
        if d1["dir"] == ("BULL" if is_ce else "BEAR") and d1["conf"] >= 60:
            go.append(f"Analyst {d1['dir']} {d1['conf']}%")
        if idx_px and p.get("idx_best") and abs(float(idx_px) - float(p["idx_best"])) / float(idx_px) * 100 <= ST_NEAR_BEST:
            go.append(f"{parts[0]} abhi bhi naya {'high' if is_ce else 'low'}")
        if trend_now:
            go.append("bazaar TREND")
        if len(go) >= 2:
            tg_pct = (float(p["target_price"]) / entry - 1) * 100 if not p.get("tgt_ext") else float(p.get("tgt_step") or ST_EXT_MIN)
            step = max(ST_EXT_MIN, tg_pct / 2)
            p["tgt_step"], p["tgt_ext"] = step, int(p.get("tgt_ext") or 0) + 1
            old_t = float(p["target_price"])
            p["target_price"] = round(p["ltp"] * (1 + step / 100.0), 2)
            lk = round(entry + (p["ltp"] - entry) * ST_LOCK, 2)
            if lk > float(p["sl_price"]):
                p["sl_price"], p["lock_tier"] = lk, f"ST{p['tgt_ext']}"
            log(f"🚀 SMART TARGET #{p['tgt_ext']} {p['symbol']}: {', '.join(go)} — chaal jaari, book nahi kiya. Target ₹{round(old_t, 2)} → ₹{p['target_price']}, "
                f"SL ₹{p['sl_price']} (kam se kam +{round((float(p['sl_price']) / entry - 1) * 100, 1)}% pakka)", "SUCCESS")
        else:
            reason = "MAX TARGET ACHIEVED" if not p.get("tgt_ext") else f"SMART TARGET BOOK (#{p['tgt_ext']} ke baad chaal ruki)"
    elif p["ltp"] >= float(p["target_price"]) and not p.get("run"):
        if s.get("_risk_agent") and trend_now:
            # 🚀 Trade Profit Run: target par band nahi — 70% munafa lock karke aage chalne do
            p["run"] = True
            _lock(entry + (p["ltp"] - entry) * 0.7, "RUN", "🚀 TRADE PROFIT RUN (TREND) — target ke baad bhi, 70% lock")
        else:
            reason = "MAX TARGET ACHIEVED"
    elif p.get("run") and not trend_now:
        reason = "PROFIT RUN BOOKED (TREND khatam)"
    return reason


def monitor_positions_locked(s, brokers, mode):
    unreal, remaining = 0.0, []
    closed = db_get("closed_trades", [])
    closed_changed = False
    _, _, eff_tsl = get_effective_risk(s)
    now = time.time()
    open_ids = {str(x.get("id")) for x in runtime["open_positions"]}
    dec_cache = {}

    for p in runtime["open_positions"]:
        is_live = str(p.get("mode", mode)) == "LIVE"
        # LIVE aur PAPER dono me Kotak ka asli option LTP (har 2s, Kotak par bojh kam). Nakli daam ka rasta hata diya.
        real = None
        if now - float(p.get("ltp_ts", 0)) >= 2.0 or p.get("price_src") == "NO_FEED":
            real = get_live_option_ltp(brokers, p["symbol"])
            if real:
                p["ltp_ts"] = now
        if real:
            p["ltp"], p["price_src"] = real, "BROKER"
        elif now - float(p.get("ltp_ts", 0)) > 10:
            p["price_src"] = "NO_FEED"
            if now - p.get("feed_warn_ts", 0) > 60:
                p["feed_warn_ts"] = now
                if is_live:
                    add_log(f"LIVE {p['symbol']}: asli LTP nahi mil raha — SL broker app me khud lagayein.", "WARN")
                else:
                    add_log(f"PAPER {p['symbol']}: Kotak se asli bhav nahi mil raha — position ruki hai (nakli daam se exit nahi karenge).", "WARN")

        entry = float(p["entry_price"])
        p["high_ltp"] = max(float(p.get("high_ltp", p["ltp"])), p["ltp"])
        p["pnl"] = round((p["ltp"] - entry) * int(p["qty"]), 2)

        if p.get("price_src") == "NO_FEED":
            unreal += float(p["pnl"])
            remaining.append(p)
            continue

        trend_now = SMART["regime"] == "TREND" and now - SMART["at"] <= 900

        def _get_dec(sym):
            if sym not in dec_cache:
                dec_cache[sym] = analyst_decision(sym)
            return dec_cache[sym]
        reason = _exit_rules(p, s, trend_now, eff_tsl, now, open_ids, _get_dec, add_log,
                             idx_px=_idx_now(str(p.get("symbol", "")).split()[0]),
                             regime=SMART["regime"] if now - SMART["at"] <= 900 else "MIXED")

        if reason and now - p.get("exit_failed_ts", 0) < 10:
            reason = None

        if reason and _close_position(p, p.get("mode", mode), brokers, reason, closed):
            closed_changed = True
            add_log(f"EXIT {p['symbol']} @ Rs.{p['ltp']} ({reason}) | P&L: Rs.{p['pnl']}", "SUCCESS" if p["pnl"] >= 0 else "WARN")
        else:
            unreal += float(p["pnl"])
            remaining.append(p)

    if closed_changed:
        db_set("closed_trades", closed[:100])
    runtime["open_positions"] = remaining
    runtime["unrealized_pnl"] = round(unreal, 2)
    persist_engine_state_locked(force=closed_changed)


def _exp_date(v):
    from datetime import datetime as _dt
    t = str(v or "").strip()[:11]
    for f in ("%Y-%m-%d", "%d-%b-%Y", "%d-%m-%Y", "%d%b%Y", "%d %b %Y"):
        try:
            return _dt.strptime(t if f != "%Y-%m-%d" else t[:10], f).date()
        except Exception:
            continue
    return None


def _same_expiry(a, b):
    da, db_ = _exp_date(a), _exp_date(b)
    return bool(da and db_ and da == db_)


def live_contract(symbol):
    fn = getattr(UniversalBrokerEngine, "get_option_info", None)
    try:
        return fn(symbol) if callable(fn) else None
    except Exception:
        return None


def _spread_block(s, brokers, symbol):
    """Bid-Ask spread bada (option patla) ho to entry rokna — slippage se bachav. Depth na mile to rok nahi."""
    fn = getattr(UniversalBrokerEngine, "get_depth", None)
    if not callable(fn):
        return None
    for b in brokers:
        if b.get("trade_permission") and str(b.get("broker_type", "")).upper() == "KOTAK_NEO":
            try:
                dp = fn(decrypt_broker(b), symbol)
            except Exception:
                dp = None
            if dp and dp["spread_pct"] > float(s.get("max_spread_pct", 3.0)):
                return f"{symbol} ka Bid-Ask spread {dp['spread_pct']}% (bid {dp['bid']} / ask {dp['ask']}) — max {s.get('max_spread_pct', 3.0)}% se zyada, slippage ka khatra."
            return None
    return None


def _no_contract_msg(symbol):
    """Asli wajah batao: scrip master load nahi hua, ya load hai par ye strike/contract list me nahi mila."""
    if not SCRIP_STATUS.get("ok"):
        return f"Kotak scrip master abhi taiyar nahi ({SCRIP_STATUS.get('msg', '--')}). 1-2 min ruken."
    return f"{symbol} ka contract Kotak scrip list me nahi mila (scrip: {SCRIP_STATUS.get('msg', '--')}). Ye screenshot Claude ko bhejein."


def _otm_symbol(symbol, k):
    """'NIFTY 25800 PE' -> k strike OTM (CE upar, PE neeche)."""
    try:
        sym, strike, side = symbol.split()
        st = STEP_MAP.get(sym, 50)
        return f"{sym} {int(strike) + (st * k if side == 'CE' else -st * k)} {side}"
    except Exception:
        return None


BUDGET_MIN_PREMIUM = 20.0  # isse sasta option = lottery, nahi lenge


def trade_capital(s, mode):
    """PAPER: Risk tab ka Capital. LIVE: Kotak ka asli fund (aapki 'LIVE max' seema ke andar, 0 = poora fund).
    LIVE me fund pata na ho to None (order nahi)."""
    if mode != "LIVE":
        return max(1000.0, float(s.get("daily_capital", 5000.0))), None
    net = FUNDS.get("net")
    if net is None or time.time() - float(FUNDS.get("ok_at", 0)) > 900:
        return None, "LIVE order roka: Kotak ka fund abhi pata nahi (har 5 min jaanch hoti hai). Demat ON + Test Login dekhein."
    cap = float(net)
    if s.get("live_cap_auto", True):
        # AUTO: Risk Agent bazaar dekh kar fund ka 20-50% tay karta hai; uska taaza faisla na ho to 30%
        fresh = RISK_AGENT["vals"] and time.time() - RISK_AGENT["at"] <= 600
        pct = float(RISK_AGENT["vals"].get("live_cap_pct", 30)) if fresh else 30.0
        return cap * pct / 100.0, None
    lim = float(s.get("live_cap_limit", 0) or 0)
    if lim > 0:
        cap = min(cap, lim)
    return cap, None


def build_entry(s, brokers, mode, symbol, qty, auto_lot=False):
    plan, err = _build_entry_one(s, brokers, mode, symbol, qty, auto_lot)
    if err and auto_lot and s.get("budget_strike", True) and "capital Rs." in err:
        sym0 = symbol.split()[0]
        steps = (1,) if expiry_today(sym0) else (1, 2)  # expiry din: door ka OTM bahut tez pighalta — sirf 1 strike
        for k in steps:
            alt = _otm_symbol(symbol, k)
            if not alt:
                break
            p2, e2 = _build_entry_one(s, brokers, mode, alt, qty, auto_lot)
            if p2 and p2["entry"] >= BUDGET_MIN_PREMIUM:
                p2["symbol"], p2["note"] = alt, f"capital ke hisaab se {k} strike OTM ({symbol.split()[1]} ki jagah)"
                return p2, None
            if p2 or (e2 and "capital Rs." not in e2):
                break  # sasta par lottery jaisa, ya koi aur rukawat — aage nahi
        try:
            need = re.search(r"= ?Rs\.(\d+)|Rs\.(\d+) capital", err)
            need = (need.group(1) or need.group(2)) if need else "?"
        except Exception:
            need = "?"
        cap = round(trade_capital(s, mode)[0] or 0)
        err = (f"💰 {symbol}: ATM ka 1 lot ~Rs.{need}, capital Rs.{cap}. "
               f"{len(steps)} strike OTM tak bhi fit/surakshit (Rs.{int(BUDGET_MIN_PREMIUM)}+ bhav) nahi mila — trade chhoda.")
    return plan, err


def _build_entry_one(s, brokers, mode, symbol, qty, auto_lot=False):
    info = None
    if mode == "LIVE":
        info = live_contract(symbol)
        if not info:
            return None, "LIVE order roka: " + _no_contract_msg(symbol)
        if auto_lot:
            qty = info["lot"]
        elif qty % info["lot"] != 0:
            return None, f"LIVE order roka: {symbol.split()[0]} ka asli lot size {info['lot']} hai. Qty uske multiple me daalein."
        ltp = get_live_option_ltp(brokers, symbol)
        if not ltp:
            return None, "LIVE order roka: broker se asli option price nahi mila (broker_engine me get_ltp chahiye)."
        entry = ltp
        cap, cerr = trade_capital(s, "LIVE")
        if cerr:
            return None, cerr
        if entry * qty > cap:
            return None, f"LIVE order roka: Rs.{round(entry * qty)} capital Rs.{round(cap)} se zyada hai (Kotak fund / LIVE seema)."
        err = _spread_block(s, brokers, symbol)
        if err:
            return None, "LIVE order roka: " + err
        if FUNDS.get("net") is not None and time.time() - float(FUNDS.get("ok_at", 0)) < 900 and FUNDS["net"] < entry * qty * 1.02:
            return None, f"LIVE order roka: Kotak me fund Rs.{FUNDS['net']} hai, chahiye ~Rs.{round(entry * qty)}."
    else:
        # PAPER, par asli bazaar ka daam: Kotak scrip + Kotak LTP. Order nahi jata, paisa nahi lagta.
        info = live_contract(symbol)
        if not info:
            return None, "PAPER (asli bhav): " + _no_contract_msg(symbol) + " Nakli daam se trade nahi lenge."
        if auto_lot:
            qty = info["lot"]
        elif qty % info["lot"] != 0:
            return None, f"{symbol.split()[0]} ka asli lot size {info['lot']} hai. Qty uske multiple me daalein."
        ltp = get_live_option_ltp(brokers, symbol)
        if not ltp:
            return None, f"PAPER (asli bhav): {symbol} ka Kotak LTP nahi mila — entry nahi li."
        entry = ltp
        cap = max(1000.0, float(s.get("daily_capital", 5000.0)))
        if entry * qty > cap:
            return None, f"PAPER (asli bhav): {symbol} x{qty} = Rs.{round(entry * qty)} capital Rs.{round(cap)} se zyada (asli me bhi itna lagta). Risk tab me capital badhayein."
        err = _spread_block(s, brokers, symbol)
        if err:
            return None, "PAPER (asli bhav): " + err
    eff_sl, eff_tgt, _ = get_effective_risk(s)
    return {
        "price_mode": "REAL",   # hamesha Kotak ka asli bhav (nakli daam ka rasta hata diya)
        "qty": qty,
        "contract": info["ts"],
        "expiry": info["expiry"],
        "entry": entry,
        "sl": round(entry * (1.0 - eff_sl / 100.0), 2),
        "tgt": round(entry * (1.0 + eff_tgt / 100.0), 2),
    }, None


def rollover_day_locked():
    today = now_ist().strftime("%Y-%m-%d")
    if runtime["trade_date"] != today:
        runtime["trade_date"] = today
        runtime["realized_pnl"] = 0.0
        runtime["profit_lock"], runtime["profit_peak"] = None, 0.0
        runtime["day_lock"], runtime["day_peak"], runtime["guard_stop"] = {}, 0.0, None
        runtime["ml_floor"] = None
        # kal ki lagatar-nuksaan ginti / cooling / trend-din aaj par na chadhe (kal 1 nuksaan + aaj pehla nuksaan = cooling galat)
        runtime["sl_streak"], runtime["cool_until"], runtime["trend_day"], runtime["need_conf"] = 0, 0, {}, 0
        if runtime["status_text"] in ("TARGET_HIT", "KILL_SWITCH", "MARKET_CLOSED", "DAY_LOCKED", "PROFIT_GUARD"):
            runtime["status_text"] = "STOPPED"
        add_log(f"Naya trading din ({today}): Realized P&L reset.", "INFO")
        persist_engine_state_locked()


PYR_MIN_PROFIT = 10.0   # trade kam se kam +10% munafe me ho
PYR_SL_PCT = 4.0        # naye lot ka SL (tight)


def _try_pyramid_locked(s, brokers, mode, now_ts):
    """📈 Munafe wale trade me 1 lot aur — sirf jab: +10% munafa, bazaar TREND, Super Analyst usi disha me,
    aur pehle lot ka PAKKA (lock) munafa naye lot ke poore SL nuksaan se zyada ho. Yani dono milakar nuksaan nahi."""
    trend_now = SMART["regime"] == "TREND" and now_ts - SMART["at"] <= 900
    if not trend_now:
        return False
    for p in list(runtime["open_positions"]):
        if p.get("strategy") == "Manual Order" or p.get("pyr_parent") or p.get("pyr_done") or p.get("price_src") == "NO_FEED":
            continue
        if p.get("mode") == "LIVE" and p.get("entry_state") != "FILLED":
            continue
        if now_ts - float(p.get("pyr_try_ts", 0)) < 120:
            continue
        entry, ltp, sl, q = _entry_px(p), float(p.get("ltp") or 0), float(p.get("sl_price") or 0), int(p.get("qty") or 0)
        if entry <= 0 or ltp <= 0 or (ltp - entry) / entry * 100 < PYR_MIN_PROFIT:
            continue
        parts = str(p.get("symbol", "")).split()
        if len(parts) != 3:
            continue
        dec = analyst_decision(parts[0])
        if dec["dir"] != ("BULL" if parts[2] == "CE" else "BEAR"):
            continue
        p["pyr_try_ts"] = now_ts
        plan, err = build_entry(dict(s, budget_strike=False), brokers, mode, p["symbol"], LOT_MAP.get(parts[0], 65), auto_lot=True)
        if err:
            if now_ts - runtime.get("pyr_log", 0) > 600:
                runtime["pyr_log"] = now_ts
                add_log(f"📈 Pyramid ka mauka tha ({p['symbol']} +{round((ltp - entry) / entry * 100, 1)}%), par lot nahi juda: {err}", "INFO")
            continue
        inv_open = sum(_entry_px(x) * int(x.get("qty") or 0) for x in runtime["open_positions"])
        cap_total = (trade_capital(s, mode)[0] or 0) if mode == "LIVE" else max(1000.0, float(s.get("daily_capital", 5000.0)))
        if inv_open + plan["entry"] * plan["qty"] > cap_total:
            if now_ts - runtime.get("pyr_log", 0) > 600:
                runtime["pyr_log"] = now_ts
                add_log(f"📈 Pyramid ruka: sab trade milakar ₹{round(inv_open + plan['entry'] * plan['qty'])} capital ₹{round(cap_total)} se zyada ho jata.", "INFO")
            continue
        add_sl = round(plan["entry"] * (1 - PYR_SL_PCT / 100.0), 2)
        locked = (sl - entry) * q
        add_risk = (plan["entry"] - max(add_sl, sl)) * plan["qty"]
        if locked < add_risk:
            if now_ts - runtime.get("pyr_log", 0) > 600:
                runtime["pyr_log"] = now_ts
                add_log(f"📈 Pyramid ruka: {p['symbol']} ka pakka munafa ₹{round(locked)} naye lot ke risk ₹{round(add_risk)} se kam — "
                        f"lot badhane se nuksaan ka khatra, isliye nahi joda.", "INFO")
            continue  # pakka munafa kam — naya lot dono ko nuksaan me la sakta hai
        acc_tag, ok = dispatch_order(mode, brokers, p["symbol"], "BUY", plan["qty"], plan["entry"], product="MIS")
        runtime["last_entry_ts"] = now_ts
        if not ok:
            return True
        p["pyr_done"] = True
        why = (f"📈 Pyramid: {p['symbol']} +{round((ltp - entry) / entry * 100, 1)}% munafe me, TREND + Analyst {dec['dir']} {dec['conf']}% sath — 1 lot aur "
               f"(pakka munafa ₹{round(locked)} ≥ naye lot ka risk ₹{round(add_risk)})")
        runtime["open_positions"].append({
            "id": f"PYR{int(time.time() * 1000)}", "mode": mode, "contract": plan["contract"], "expiry": plan["expiry"],
            "strategy": f"{p.get('strategy', 'Auto')} + Pyramid", "broker": acc_tag, "symbol": p["symbol"], "side": p.get("side"),
            "why": why, "product": "MIS", "hold": "INTRADAY", "price_mode": plan["price_mode"], "ltp_ts": time.time(),
            "qty": plan["qty"], "entry_price": plan["entry"], "ltp": plan["entry"], "high_ltp": plan["entry"],
            "sl_price": max(add_sl, sl), "target_price": max(float(p.get("target_price") or 0), plan["tgt"]),
            "pnl": 0.0, "entry_time": now_ist().strftime("%H:%M:%S"), "open_ts": time.time(), "pyr_parent": p["id"],
        })
        if mode == "LIVE":
            _live_after_entry_locked(runtime["open_positions"][-1], plan["entry"])
        persist_engine_state_locked()
        add_log(f"{'LIVE' if mode == 'LIVE' else 'PAPER'} {why}", "SUCCESS")
        _tg_entry(runtime["open_positions"][-1], "PYRAMID")
        return True
    return False


def _auto_trades_today():
    """Aaj ke Auto trade (band + khule). Manual aur Pyramid ka joda hua lot nahi gina."""
    today = now_ist().strftime("%Y-%m-%d")
    n = sum(1 for r in (db_get("trade_ledger", None) or []) if r.get("d") == today
            and "Manual" not in str(r.get("st", "")) and "Pyramid" not in str(r.get("st", "")))
    n += sum(1 for p in runtime["open_positions"] if p.get("strategy") != "Manual Order" and not p.get("pyr_parent"))
    return n


def _day_lock_locked(why):
    """🔐 Din ka taala: Target / Kill-Switch / Profit Run / Munafa guard ke baad us din Auto dobara ARM nahi hoga."""
    runtime["day_lock"] = {"d": now_ist().strftime("%Y-%m-%d"), "why": str(why)[:120], "t": now_ist().strftime("%H:%M")}


def _day_locked():
    dl = runtime.get("day_lock") or {}
    return dl.get("why") if dl.get("d") == now_ist().strftime("%Y-%m-%d") else None


def _risk_room(s, total_pnl, profit_lock=None):
    """🛡️ Naye trade ka SL nuksaan kitna ho sakta: Max Loss ka trade_risk_pct% · aaj ki bachi Max Loss · Profit Run me lock ke upar ka hissa."""
    ml = abs(float(s.get("daily_max_loss", 500) or 500))
    pct = float(s.get("trade_risk_pct", 50) or 50) / 100.0
    # har trade din ki Max Loss ka pct% AUR ghaate ke baad bachi seema ka bhi sirf pct% — ek ghaate ke baad bhi recovery ke 2+ mauke bachein
    room = min(ml * pct, (ml + float(total_pnl)) * pct) if float(total_pnl) < 0 else ml * pct
    if profit_lock is not None:
        room = min(room, float(total_pnl) - float(profit_lock))
    return round(room, 2)


RISK_MIN_SL = 3.0   # risk-seema ke liye SL isse tight nahi (option ki choti halchal me hi kat jayega)
RISK_SLIP_PCT = 1.0  # SL ke neeche bikne ka andaza (21 Dec: SL 266.2, bika 263.9)
RISK_CHARGES = 50.0  # ek trade ka andazan kharcha (STT, exchange, GST, stamp)
TREND_DAY_PCT = 0.4  # index din me itna % gira/chadha + EMA usi taraf = saaf trend
EARLY_FROM = "09:16"     # default: isse pehle kabhi Auto entry nahi (Setting "early_from" se badle)
EARLY_CONF = 85          # jaldi entry ke liye Analyst ka kam se kam bharosa
EARLY_DAY_PCT = 0.3      # jaldi entry: index din me usi disha me itna % chal chuka ho


def _early_ok(direction, conf, day_chg, tech):
    """⚡ Pehli-entry samay se pehle bhi trade? Sirf jab Analyst 85%+ aur bhav (din ki chaal + EMA) usi disha me saaf."""
    t = tech or {}
    if conf < EARLY_CONF or not (t.get("ema9") and t.get("ema21")):
        return False
    if direction == "BULL":
        return day_chg >= EARLY_DAY_PCT and t["ema9"] > t["ema21"]
    if direction == "BEAR":
        return day_chg <= -EARLY_DAY_PCT and t["ema9"] < t["ema21"]
    return False


EV_DELTA = {-2: 0.7, -1: 0.6, 0: 0.5, 1: 0.4, 2: 0.3, 3: 0.22, 4: 0.15}   # 1 ITM / ATM / 1-4 OTM — andazan delta (index 1 point → option kitna)
EV_FAR = (3, 4)      # 💡 chhoti seema/capital: paas ke strike fit na hon to 3-4 OTM sasta option bhi tolo (expiry din nahi)
EV_KN = {-2: "2 ITM", -1: "1 ITM", 0: "ATM", 1: "1 OTM", 2: "2 OTM", 3: "3 OTM", 4: "4 OTM"}
EV_MIN_RR = 1.0      # andazan munafa kam se kam risk ke barabar
SAME_IDX_PROFIT = 3.0  # usi index me doosra strike tabhi jab pehla trade itne % munafe me ho


def _win_prob(conf, sym):
    """Jeet ka andaza: Analyst bharosa (40%→40%, 50%→45%, 100%→70%) + aapke apne 10 din ka us index ka jeet % (Data Agent, 5+ trade ho to).
    (pehle 50% se kam bharosa bhi 45% gina jaata tha — 40% wala trade 50% jaisa bada lagta tha, 24 Dec FINNIFTY PE 2 lot)"""
    p = 0.45 + 0.25 * (max(0.0, min(100.0, float(conf or 0))) - 50.0) / 50.0
    st = (_DATA_AGENT.get("stats") or {}).get(sym) or {}
    if int(st.get("n") or 0) >= 5:
        p = 0.5 * p + 0.5 * float(st.get("win") or 0) / 100.0
    return max(0.2, min(0.8, p))


def _exp_move(sym, spot):
    """Index aage kitne point chal sakta: aaj ki bachi ausat chaal (5 din ka range) ka aadha; data na ho to 0.4%."""
    try:
        used, adr = day_range_used(sym)
    except Exception:
        used, adr = None, None
    if adr:
        return float(adr) * max(0.25, 1 - float(used or 0) / 100.0) * 0.5
    return float(spot or 0) * 0.004


def _ev_fit(pl, k, room, inv_open, cap_total, p, move, delta=None):
    """Ek strike: total paisa + risk-seema me fit (zarurat ho to SL tight, kam se kam 3%) aur andazan munafa (EV).
    Lautata (dict, None) ya (None, wajah). EV = jeet% × munafa − haar% × risk (kharcha + slippage shamil)."""
    entry, q = float(pl["entry"]), int(pl["qty"])
    inv = entry * q
    if inv_open + inv > cap_total:
        return None, f"paisa ₹{round(inv_open + inv)} > capital ₹{round(cap_total)}"
    sl = float(pl["sl"])
    sl0 = (entry - sl) / entry * 100 if entry else 0
    risk = (entry - sl + entry * RISK_SLIP_PCT / 100.0) * q + RISK_CHARGES
    pp, note = p, ""
    if risk > room:
        need = ((room - RISK_CHARGES) / inv * 100 - RISK_SLIP_PCT) if inv else 0
        if need < RISK_MIN_SL:
            return None, f"SL risk ₹{round(risk)} > jagah ₹{round(max(room, 0))}"
        sl = round(entry * (1 - need / 100.0), 2)
        risk = (entry - sl + entry * RISK_SLIP_PCT / 100.0) * q + RISK_CHARGES
        if sl0 > 0:
            pp = p * (0.3 + 0.7 * min(1.0, need / sl0))   # tight SL = bazaar ki aam halchal me katne ka khatra (doori ke anupaat me)
        note = f"SL {round(need, 1)}% (risk-seema ₹{round(room)})"
    d = delta if delta is not None else EV_DELTA.get(k, 0.4)
    tgt = float(pl.get("tgt") or entry * 1.2)
    gain = min(d * move, max(0.0, tgt - entry)) * q - RISK_CHARGES
    ev = pp * gain - (1 - pp) * risk
    return {"plan": dict(pl, sl=sl), "risk": round(risk), "gain": round(gain), "ev": round(ev), "p": round(pp * 100), "note": note, "k": k}, None


def _ev_ok(r):
    return r["ev"] > 0 and r["gain"] >= EV_MIN_RR * r["risk"]


KELLY_FULL = 0.35   # bazaar ka "bharosa" (Kelly hissa) itna ya zyada = risk-seema poori istemal
KELLY_MIN = 0.25    # bharosa kam ho tab bhi seema ka kam se kam itna hissa (1 lot to fit ho)


def _conviction(r):
    """Bazaar ke hisaab se kitna daav: Kelly = jeet% − haar% / (munafa÷risk). Lautata 0..1 (risk-seema ka hissa)."""
    p = r["p"] / 100.0
    rr = r["gain"] / r["risk"] if r["risk"] > 0 else 0
    if rr <= 0:
        return 0.0, 0.0
    f = p - (1 - p) / rr
    return max(0.0, min(1.0, max(KELLY_MIN, f / KELLY_FULL))) if f > 0 else 0.0, f


def _best_lots(pl, k, room, inv_open, cap_total, pw, mv, max_lots, delta=None, fund=None):
    """🎯 Ek strike par 1..max_lots lot tolo (capital, fund, risk-seema me) — jitne lot me andazan munafa (EV) sabse zyada.
    Lautata (sabse achha r, wajah). Koi bhi lot munafe layak na ho to 1 lot wala r (sirf report ke liye)."""
    lot = int(pl["qty"])
    best, first, why = None, None, None
    for n in range(1, max(1, int(max_lots)) + 1):
        q = lot * n
        if fund is not None and float(pl["entry"]) * q * 1.02 > fund:
            why = why or f"Kotak fund ₹{round(fund)} me {n} lot nahi"
            break
        r, wn = _ev_fit(dict(pl, qty=q), k, room, inv_open, cap_total, pw, mv, delta)
        if not r:
            why = why or wn
            break   # zyada lot aur bhi bahar
        r["lots"] = n
        first = first or r
        # 🎯 bazaar ki halat: bharosa kam → risk-seema ka chhota hissa (kam lot); 1 lot hamesha jaanch me
        cv, kf = _conviction(r)
        r["conv"], r["kelly"] = round(cv * 100), round(kf * 100)
        if n > 1 and r["risk"] > room * cv:
            continue
        if _ev_ok(r) and (best is None or r["ev"] > best["ev"]):
            best = r
    return (best or first), why


def _same_ok(same, ltp_key="ltp", entry_key="entry_price"):
    """Usi index + usi disha me pehle se trade: doosra strike tabhi jab sab khule wale SAME_IDX_PROFIT% munafe me (ghate me average nahi)
    AUR unka SL entry ke upar aa chuka ho (munafa pakka) — doosre ka risk usi pakke munafe ke andar rakha jaata hai (_same_locked)."""
    return all(float(p.get(ltp_key) or 0) >= float(p.get(entry_key) or 0) * (1 + SAME_IDX_PROFIT / 100.0)
               and float(p.get("sl_price") or 0) > float(p.get(entry_key) or 0) for p in same)


def _same_locked(same, entry_key="entry_price"):
    """Pehle wale trade(on) ka pakka munafa (SL − entry) × qty — doosri strike ka max risk (23 Dec: dono saath gire)."""
    return round(sum(max(0.0, float(p.get("sl_price") or 0) - float(p.get(entry_key) or 0)) * int(p.get("qty") or 0) for p in same), 2)


def _best_pick(s, brokers, mode, picks, room, inv_open, cap_total, early):
    """🎯 Har saaf signal wale index ke 1 ITM / ATM / 1-2 OTM strike tolo — jiska andazan munafa (EV) sabse zyada aur risk se bada, wahi.
    Daam sasta/mehenga ya index kaunsa — farq nahi. Lautata (chosen, skipped)."""
    cands, skipped = [], []
    for symbol, lot, strat_name, opt_side, why in picks:
        inst = symbol.split()[0]
        want = "BULL" if opt_side == "CE" else "BEAR"
        dk = analyst_decision(inst) if s.get("analyst_mode", True) else {"dir": "WAIT", "conf": 0}
        conf = int(dk.get("conf") or 0) if dk.get("dir") == want else 55   # sirf strategy ka signal, Analyst saath nahi = kam bharosa
        if early:
            if dk.get("dir") != want or not _early_ok(want, conf, float(runtime["tick_changes"].get(inst) or 0), (ANALYST["idx"].get(inst) or {}).get("tech")):
                skipped.append(f"{inst}: jaldi entry ke liye kamzor (chahiye Analyst {EARLY_CONF}%+, din {EARLY_DAY_PCT}%+ usi disha, EMA saath)")
                continue
            why = f"{why} | ⚡ Jaldi entry ({now_ist().strftime('%H:%M')}): saaf disha, aadha risk"
        same = [p for p in runtime["open_positions"] if str(p.get("symbol", "")).split()[:1] == [inst]
                and str(p.get("symbol", "")).split()[-1:] == [opt_side]]
        if same and not _same_ok(same):
            skipped.append(f"{inst}: {'CALL' if opt_side == 'CE' else 'PUT'} pehle se khula (dugna risk nahi)")
            continue
        used = {p.get("symbol") for p in same}
        lk = _same_locked(same) if same else None   # 🔒 doosri strike: risk pehle ke pakke munafe tak
        pw = _win_prob(conf, inst)
        mv = _exp_move(inst, runtime["ticks"].get(inst))
        tried, n0 = [], len(cands)
        fund = FUNDS.get("net") if (mode == "LIVE" and FUNDS.get("net") is not None and time.time() - float(FUNDS.get("ok_at", 0)) < 900) else None
        # 2 ITM se 4 OTM tak har strike × 1..max lot — fix nahi; jisme sabse zyada faayda (expiry din door/ITM nahi)
        for k in ((-1, 0, 1) if expiry_today(inst) else ((-2, -1, 0, 1, 2) if same else (-2, -1, 0, 1, 2, 3, 4))):   # doosri strike: far OTM nahi
            sym = symbol if k == 0 else _otm_symbol(symbol, k)
            if not sym or sym in used:
                continue
            pl, err = _build_entry_one(s, brokers, mode, sym, lot, auto_lot=True)
            if not pl:
                tried.append(f"{sym.split()[1]}: {str(err)[:60]}")
                continue
            if float(pl["entry"]) < BUDGET_MIN_PREMIUM:
                continue
            room_i = room * (0.5 if inst in (runtime.get("trend_day") or {}) else 1.0)   # 📏➡️ trend din = aadha risk
            low = conf < int(s.get("min_conf", 50) or 50)   # 🎚️ 40-49% (sirf bazaar-saath ki chhoot se aaya) = kamzor daav
            if low:
                room_i *= 0.5
            if lk is not None:
                room_i = min(room_i, lk)
            r, wn = _best_lots(pl, k, room_i, inv_open, cap_total, pw, mv, 1 if low else int(s.get("max_lots_auto", 5) or 5), fund=fund)
            if not r:
                tried.append(f"{sym.split()[1]}: {wn}")
                continue
            cands.append((r, sym, strat_name, opt_side, why, inst, bool(same)))
        if len(cands) == n0:
            skipped.append(f"{inst}: {'; '.join(tried[:2]) or 'fit nahi hua'}")
    good = sorted([c for c in cands if _ev_ok(c[0])], key=lambda c: -c[0]["ev"])
    if not good:
        if cands:
            b = max(cands, key=lambda c: c[0]["ev"])
            skipped.append(f"munafa andaza kam: sabse achha {b[1]} — munafa ~₹{b[0]['gain']} / risk ₹{b[0]['risk']}, jeet ~{b[0]['p']}%")
        return None, skipped
    r, sym, strat_name, opt_side, why, inst, second = good[0]
    kn = EV_KN.get(r["k"], "")
    why = (f"{why} | 🎯 {len(cands)} strike × lot tole — sabse zyada munafa: {sym} ({kn}, ₹{round(r['plan']['entry'])}) × {r.get('lots', 1)} lot (qty {r['plan']['qty']}; "
           f"bazaar ka bharosa → risk-seema ka {r.get('conv', 100)}%) — "
           f"munafa ~₹{r['gain']} / risk ₹{r['risk']}, jeet ~{r['p']}%")
    if len(good) > 1:
        why += f" (agla: {good[1][1]} × {good[1][0].get('lots', 1)} lot ~₹{good[1][0]['ev']})"
    if r["note"]:
        why += f" | 🛡️ {r['note']}"
    if inst in (runtime.get("trend_day") or {}):
        why += " | 📏➡️ Trend din: ausat chaal paar, par saaf trend — usi disha, aadha risk"
    if second:
        why += f" | ➕ {inst} ka pehla trade {SAME_IDX_PROFIT:g}%+ munafe me — usi disha, alag strike"
    return (r["plan"], sym, int(r["plan"]["qty"]), strat_name, opt_side, why), skipped


TD_MIN_CHG = 0.6   # 📏➡️ trend din: index din me kam se kam itna % ek disha me
TD_CONF = 75       # 📏➡️ ...aur Analyst usi disha me itna bharosa


ANALYST_VETO_CONF = 50   # ⚔️ strategy (ORB/EMA/RSI) ke signal ke ulta Analyst itna % ya zyada ho = takraar, trade nahi
MIN_CONF_FLOOR = 40   # 🎚️ AUTO me bhi isse kam bharose par kabhi trade nahi (23 Dec: 32% → −₹612)


def _fast_cut_params(s, entry, regime):
    """⚡ Turant-kaatna: (option % girawat, kitne second baad, wajah). MANUAL = aapki setting; AUTO = bazaar + option bhav se."""
    if not s.get("fast_cut_auto", True):
        return float(s.get("fast_cut_pct", 1.0) or 1.0), int(s.get("fast_cut_sec", 10) or 10), "MANUAL"
    pct, sec = {"RANGE": (0.8, 6), "TREND": (1.2, 10)}.get(regime, (1.0, 8))
    why = [f"bazaar {regime or 'MIXED'}"]
    vix = float(runtime["market_intel"].get("india_vix") or 14)
    if vix >= 18:
        pct += 0.3
        why.append(f"VIX {round(vix, 1)} (zyada halchal)")
    if entry < 100:
        pct += 0.3
        why.append("sasta option (spread bada)")
    return round(min(2.0, pct), 2), sec, "AUTO: " + ", ".join(why)


def _analyst_gate(s, sym, dec):
    """🎚️ Analyst signal par trade se pehle: (1) bharosa kam se kam min_conf (gap ke beech recovery_conf)
    (2) 🌐 poora bazaar (NIFTY) saaf ulta ja raha ho to kisi bhi index par uske khilaaf nahi. Lautata wajah (rok) ya None."""
    base = int(s.get("min_conf", 50) or 50)
    conf = int(dec.get("conf") or 0)
    sup = []
    if s.get("min_conf_auto", True) and MIN_CONF_FLOOR <= conf < base and not runtime.get("need_conf"):
        # 🎚️ AUTO: kam bharosa par bhi — agar bazaar trade ke saath ho (3 me se 2)
        up = dec["dir"] == "BULL"
        for nm in (sym, "NIFTY") if sym != "NIFTY" else (sym,):
            t = (ANALYST["idx"].get(nm) or {}).get("tech") or {}
            if t.get("ema9") and t.get("ema21") and ((t["ema9"] > t["ema21"]) == up):
                sup.append(f"{nm} EMA saath")
        ch = float(runtime["tick_changes"].get(sym) or 0)
        if (ch >= 0.2 if up else ch <= -0.2):
            sup.append(f"{sym} din {round(ch, 2)}% saath")
        if len(sup) >= 2:
            base = MIN_CONF_FLOOR
    need = max(base, int(runtime.get("need_conf") or 0))
    if conf < need:
        return f"Analyst {'TEZI' if dec['dir'] == 'BULL' else 'MANDI'} sirf {conf}% — {need}% se kam bharosa"
    if len(sup) >= 2 and conf < int(s.get("min_conf", 50) or 50):
        if time.time() - runtime.get("mc_log_" + sym, 0) > 600:
            runtime["mc_log_" + sym] = time.time()
            add_log(f"🎚️ AUTO: {sym} bharosa {conf}% ({base}-{int(s.get('min_conf', 50) or 50)} ke beech), par bazaar saath ({', '.join(sup)}) — trade chalega.", "INFO")
    if s.get("trend_guard_on", True) and sym != "NIFTY":
        mk = _trend_against(dec["dir"], float(runtime["tick_changes"].get("NIFTY") or 0), (ANALYST["idx"].get("NIFTY") or {}).get("tech"))
        if mk:
            return f"poora bazaar ulta: NIFTY {mk}"
    return None


def _trend_day_ok(day_chg, dec, tech):
    """📏➡️ Din ki chaal ausat se zyada ho chuki — par saaf TREND chal raha ho to usi disha ka trade chalega.
    Lautata "BULL"/"BEAR" (sirf is disha me) ya None (rok bani rahe)."""
    if abs(float(day_chg or 0)) < TD_MIN_CHG:
        return None
    want = "BULL" if day_chg > 0 else "BEAR"
    t = tech or {}
    if dec.get("dir") != want or int(dec.get("conf") or 0) < TD_CONF or not (t.get("ema9") and t.get("ema21")):
        return None
    if (t["ema9"] > t["ema21"]) != (want == "BULL"):
        return None
    return want


def _trend_against(direction, day_chg, tech):
    """📉 Analyst ki disha din ke saaf trend ke khilaaf? (girte din CALL / chadhte din PUT) — wajah ya None."""
    t = tech or {}
    if not (t.get("ema9") and t.get("ema21")):
        return None
    ema_dn, ema_up = t["ema9"] < t["ema21"], t["ema9"] > t["ema21"]
    if direction == "BULL" and day_chg <= -TREND_DAY_PCT and ema_dn:
        return f"din {round(day_chg, 2)}% gira + EMA neeche"
    if direction == "BEAR" and day_chg >= TREND_DAY_PCT and ema_up:
        return f"din +{round(day_chg, 2)}% chadha + EMA upar"
    return None


def _fit_plan(s, symbol, plan, room, inv_open, cap_total, alt_builder):
    """Trade risk-seema aur total paise me fit karo. Kram: (1) wahi strike poore SL ke saath fit → wahi.
    (2) 1-2 strike OTM poore SL ke saath fit → wo. (3) nahi to jis strike me SL ko sabse zyada jagah mile (≥3%), uska SL tight.
    (4) kuch nahi → chhodo. Lautata (plan, symbol, note) ya (None, None, wajah). alt_builder(k) -> (symbol, plan) ya None."""
    if room <= 0:
        return None, None, f"aaj ki Max Loss me jagah nahi bachi (bachi ₹{round(max(room, 0))})"
    sym0 = symbol.split()[0]
    tried, best = [], None
    for k in [0] + list((1,) if expiry_today(sym0) else (1, 2)):
        if k == 0:
            sym, pl, note = symbol, plan, ""
        else:
            alt = alt_builder(k)
            if not alt:
                continue
            sym, pl, note = alt[0], alt[1], f"{k} strike OTM"
        entry, q = float(pl["entry"]), int(pl["qty"])
        inv = entry * q
        if inv_open + inv > cap_total:
            tried.append(f"{sym.split()[1]}: paisa ₹{round(inv_open + inv)} > capital ₹{round(cap_total)}")
            continue
        risk = (entry - float(pl["sl"]) + entry * RISK_SLIP_PCT / 100.0) * q + RISK_CHARGES   # slippage + kharcha bhi
        if risk <= room:
            return pl, sym, (note + " · risk-seema ke andar" if note else "")
        need = ((room - RISK_CHARGES) / inv * 100 - RISK_SLIP_PCT) if inv else 0
        tried.append(f"{sym.split()[1]}: SL risk ₹{round(risk)} > jagah ₹{round(room)}")
        if need >= RISK_MIN_SL and (best is None or need > best[0] + 0.01):
            best = (need, sym, dict(pl, sl=round(entry * (1 - need / 100.0), 2)), note)
    if best:
        need, sym, pl, note = best
        return pl, sym, (note + " · " if note else "") + f"SL {round(need, 1)}% (risk-seema ₹{round(room)})"
    return None, None, "; ".join(tried[:3]) or "fit nahi hua"


# 📊 Data Agent: aapke apne pichhle 10 din ke Auto trade dekh kar ghaate wala index roke
_DATA_AGENT = {"at": 0.0, "blocks": {}, "stats": {}}


def data_agent_blocks(s):
    if not s.get("data_agent_on", True):
        return {}
    if time.time() - _DATA_AGENT["at"] < 600:
        return _DATA_AGENT["blocks"]
    stats, blocks = {}, {}
    try:
        led = [r for r in (db_get("trade_ledger", None) or []) if "Manual" not in str(r.get("st", ""))]
        days = sorted({r.get("d") for r in led if r.get("d")})[-10:]
        for r in led:
            if r.get("d") not in days:
                continue
            sym = str(r.get("sym") or "").split()[:1]
            if not sym:
                continue
            st = stats.setdefault(sym[0], {"n": 0, "w": 0, "net": 0.0})
            st["n"] += 1
            st["w"] += 1 if float(r.get("n") or 0) > 0 else 0
            st["net"] = round(st["net"] + float(r.get("n") or 0), 2)
        for sym, st in stats.items():
            st["win"] = round(st["w"] * 100 / st["n"], 1) if st["n"] else 0
            if st["n"] >= 5 and st["net"] < 0 and st["win"] < 40:
                blocks[sym] = f"10 din: {st['n']} trade, jeet {st['win']}%, net ₹{st['net']}"
    except Exception as e:
        print(f"Data Agent error: {e}")
    _DATA_AGENT.update(at=time.time(), blocks=blocks, stats=stats)
    return blocks


def step_engine_locked():
    runtime["last_tick_ts"] = time.time()
    rollover_day_locked()
    s = eff_settings(db_get("settings", DEFAULT_SETTINGS))
    brokers = db_get("brokers", DEFAULT_BROKERS)
    mode = s.get("mode", "PAPER")

    if runtime["open_positions"]:
        monitor_positions_locked(s, brokers, mode)
    cap_ = runtime.get("close_all_pending")
    if cap_ and runtime["open_positions"] and time.time() - float(cap_.get("ts") or 0) >= 10:
        add_log(f"🔁 {cap_['reason']}: kuch position abhi band nahi hui — phir koshish.", "WARN")
        close_all_locked(mode, brokers, cap_["reason"], keep_overnight=cap_.get("keep", False))
    elif cap_ and not runtime["open_positions"]:
        runtime["close_all_pending"] = None

    # Intraday positions market close par band — Auto ON ho ya na ho (Overnight wali rehti hain)
    if runtime["open_positions"]:
        _open_now, _why_now = is_market_session(s)
        if _why_now == "CLOSED" and any(pos_hold(p) == "INTRADAY" for p in runtime["open_positions"]):
            n_intra = sum(1 for p in runtime["open_positions"] if pos_hold(p) == "INTRADAY")
            close_all_locked(mode, brokers, "INTRADAY SQUARE-OFF (MARKET CLOSE)", keep_overnight=True)
            add_log(f"Market close ({s.get('market_close')} IST): {n_intra} Intraday position band. Overnight wali rakhi gayi.", "WARN")

    if not runtime["auto_armed"]:
        runtime["running"] = False
        if runtime["status_text"] not in ("TARGET_HIT", "KILL_SWITCH", "MARKET_CLOSED"):
            runtime["status_text"] = "STOPPED"
        return

    # bazaar band = koi entry nahi (24x7 nakli-bhav mode hata diya; abhyas ke liye GIFT Lab)
    is_open, why = is_market_session(s)
    if why in ("PRE_OPEN", "WEEKEND", "HOLIDAY"):
        if runtime["status_text"] != "WAITING_FOR_MARKET_OPEN":
            add_log(f"ARMED: Market band hai ({why}). Open ({s.get('market_open')} IST) ka wait...", "INFO")
        runtime["running"] = False
        runtime["status_text"] = "WAITING_FOR_MARKET_OPEN"
        return
    if why == "CLOSED":
        if runtime["open_positions"]:
            close_all_locked(mode, brokers, "MARKET CLOSE SQUAREOFF", keep_overnight=True)
            add_log(f"Market Closed ({s.get('market_close')} IST). Positions squared-off.", "WARN")
        runtime["running"] = False
        runtime["auto_armed"] = False
        runtime["status_text"] = "MARKET_CLOSED"
        persist_engine_state_locked()
        return

    dl = _day_locked()
    if dl:
        runtime["running"], runtime["auto_armed"], runtime["status_text"] = False, False, "DAY_LOCKED"
        add_log(f"🔐 Aaj ka din band hai ({dl}) — Auto kal phir chalega. Manual trade khula hai.", "WARN")
        persist_engine_state_locked()
        return

    if not runtime["running"]:
        runtime["running"] = True
        runtime["status_text"] = "AUTO_RUNNING"
        add_log(f"AUTO-ENGINE STARTED ({mode} MODE).", "SUCCESS")

    total_pnl = round(runtime["realized_pnl"] + runtime["unrealized_pnl"], 2)
    day_tgt = float(s.get("daily_profit_target", 1500.0))
    # 🚀 Profit Run (sirf Risk Agent AUTO + saaf TREND): target ke baad bhi chalo, par munafa lock karke
    trend_now = SMART["regime"] == "TREND" and time.time() - SMART["at"] <= 900
    if runtime.get("profit_lock") is not None:
        runtime["profit_peak"] = max(float(runtime.get("profit_peak") or 0), total_pnl)
        runtime["profit_lock"] = max(float(runtime["profit_lock"]), round(runtime["profit_peak"] * 0.7, 2))
        stop_why = None
        if total_pnl <= runtime["profit_lock"]:
            stop_why = f"munafa lock par aaya (Rs.{runtime['profit_lock']}, sabse upar Rs.{runtime['profit_peak']})"
        elif not trend_now or not s.get("_risk_agent"):
            stop_why = "TREND khatam / Risk Agent MANUAL"
        if stop_why:
            close_all_locked(mode, brokers, "PROFIT RUN BOOKED", keep_overnight=True)
            runtime["running"], runtime["auto_armed"], runtime["status_text"] = False, False, "TARGET_HIT"
            _day_lock_locked(f"Profit Run booked ₹{total_pnl}")
            add_log(f"🚀 Profit Run band — {stop_why}. Aaj ka munafa Rs.{total_pnl} bacha liya. Engine stopped.", "SUCCESS")
            runtime["profit_lock"] = None
            persist_engine_state_locked()
            return
    elif total_pnl >= day_tgt:
        if s.get("_risk_agent") and trend_now:
            runtime["profit_peak"] = total_pnl
            runtime["profit_lock"] = round(max(day_tgt * 0.8, total_pnl * 0.7), 2)
            add_log(f"🚀 Target Rs.{round(day_tgt)} poora! Bazaar TREND hai — Profit Run chalu: Rs.{runtime['profit_lock']} pakka lock, "
                    f"aage jitna mile (munafa upar jaane par lock bhi upar khiskega, sabse upar ka 70%).", "SUCCESS")
        else:
            close_all_locked(mode, brokers, "DAILY TARGET HIT", keep_overnight=True)
            runtime["running"], runtime["auto_armed"], runtime["status_text"] = False, False, "TARGET_HIT"
            _day_lock_locked(f"Target ₹{total_pnl} poora")
            add_log(f"DAILY TARGET ACHIEVED (Rs.{total_pnl})! Engine stopped.", "SUCCESS")
            persist_engine_state_locked()
            return
    if total_pnl <= -abs(float(s.get("daily_max_loss", 500.0))):
        close_all_locked(mode, brokers, "MAX LOSS KILL-SWITCH")
        runtime["running"], runtime["auto_armed"], runtime["status_text"] = False, False, "KILL_SWITCH"
        _day_lock_locked(f"Kill-Switch ₹{total_pnl}")
        add_log(f"KILL-SWITCH HIT (Rs.{total_pnl})! All positions closed.", "ERROR")
        persist_engine_state_locked()
        return

    # 💰 Din ka munafa guard — sirf BOOK hue munafe par (khule trade ka munafa trade ke apne ummeed-niyam sambhalte hain).
    #    Book hua munafa sabse upar se itna % ghat jaye (baad ke nuksaan wale trade) → aaj nayi Auto entry band; khule trade chalte rahenge.
    rp = round(float(runtime.get("realized_pnl") or 0.0), 2)
    runtime["day_peak"] = max(float(runtime.get("day_peak") or 0.0), rp)
    if s.get("profit_guard_on", True) and runtime.get("profit_lock") is None and not runtime.get("guard_stop"):
        pk, gb = runtime["day_peak"], float(s.get("day_giveback_pct", 40) or 40)
        if pk >= max(1000.0, day_tgt * 0.25) and rp <= round(pk * (1 - gb / 100.0), 2):
            runtime["guard_stop"] = f"💰 Munafa guard: aaj book hua munafa sabse upar ₹{round(pk)} tha, {int(gb)}% ghat kar ₹{rp} — nayi Auto entry band (khule trade apne niyam se)"
            add_log(runtime["guard_stop"] + ".", "SUCCESS")
            persist_engine_state_locked()

    frozen = price_frozen_secs("NIFTY")
    if frozen > 300:
        if runtime["status_text"] != "PRICE_FROZEN":
            how = "abhi tak nahi hila" if frozen > 86400 else f"{int(frozen // 60)} min se nahi hila"
            add_log(f"NIFTY ka bhav {how} (market band / feed ruka). Nakli bhav par nayi entry roki gayi.", "WARN")
        runtime["status_text"] = "PRICE_FROZEN"
        return
    if runtime["status_text"] == "PRICE_FROZEN":
        runtime["status_text"] = "AUTO_RUNNING"
        add_log("NIFTY ka bhav phir hilne laga — entry dobara chalu.", "SUCCESS")

    runtime["tick_counter"] += 1
    now_ts = time.time()
    max_open = int(s.get("max_open_positions", 2))
    auto_open = [p for p in runtime["open_positions"] if p.get("strategy") != "Manual Order"]  # aapke manual trade alag gine
    if (now_ts - runtime.get("last_entry_ts", 0.0)) < 25.0 or len(auto_open) >= max_open:
        return
    if time.time() - runtime.get("last_market_fetch_ts", 0.0) > 90:
        if runtime["tick_counter"] % 30 == 0:
            add_log("Market feed purana hai (90s+). Nayi entry ruki hui hai.", "WARN")
        return
    if now_ts < runtime.get("cool_until", 0):
        if now_ts - runtime.get("cool_log", 0) > 600:
            runtime["cool_log"] = now_ts
            add_log(f"🧊 Cooling-off chalu — {int((runtime['cool_until'] - now_ts) // 60)} min baad Auto phir entry lega.", "INFO")
        return
    if runtime.get("slip_pause") and runtime.get("slip_day") == now_ist().strftime("%Y-%m-%d") and s.get("mode") == "LIVE":
        if now_ts - runtime.get("slip_log", 0) > 900:
            runtime["slip_log"] = now_ts
            add_log("⛔ Slippage guard: aaj LIVE auto entry band (2 baar bada slippage).", "WARN")
        return
    if time.time() - APP_START_TS < BOOT_GRACE:
        # 🔄 update/restart ke baad pehle 90 sec nayi entry nahi — Render par purana server kuch der saath chalta hai (dugna trade na ho).
        #    Khule trade ki nigrani chalu rehti hai (wo Firebase se waapas load hote hain).
        if not runtime.get("boot_log"):
            runtime["boot_log"] = True
            add_log(f"🔄 Server abhi chalu hua — {BOOT_GRACE} sec tak nayi Auto entry nahi (update ke waqt purana server bhi chal raha ho sakta hai). Khule trade ki nigrani chalu.", "INFO")
        return
    if runtime.get("guard_stop"):
        if now_ts - runtime.get("gs_log", 0) > 1800:
            runtime["gs_log"] = now_ts
            add_log(runtime["guard_stop"] + ".", "INFO")
        return
    mtd = int(s.get("max_trades_day", 6) or 6)
    if _auto_trades_today() >= mtd:
        if now_ts - runtime.get("mtd_log", 0) > 1800:
            runtime["mtd_log"] = now_ts
            add_log(f"🔢 Aaj {mtd} Auto trade ho gaye (din ki seema) — aur nayi Auto entry nahi. Kharcha + zyada trading se bachav. "
                    f"Khule trade ki nigrani chalu; Manual trade khula hai.", "INFO")
        return
    first_entry = str(s.get("first_entry", "09:45"))
    early = False
    if now_ist().strftime("%H:%M") < first_entry:
        if s.get("early_entry_auto", True) and now_ist().strftime("%H:%M") >= str(s.get("early_from", EARLY_FROM)):
            early = True     # ⚡ sirf mazboot + saaf disha wala trade, aadhe risk par (neeche jaanch)
        else:
            if now_ts - runtime.get("early_log", 0) > 600:
                runtime["early_log"] = now_ts
                add_log(f"🕘 {first_entry} se pehle Auto entry nahi — shuru ki uthal-puthal me pichhle trade zyada kate (Master Agent).", "INFO")
            return
    last_entry = str(s.get("last_entry", "14:45"))
    if now_ist().strftime("%H:%M") >= last_entry:
        if now_ts - runtime.get("late_log", 0) > 900:
            runtime["late_log"] = now_ts
            add_log(f"🕒 {last_entry} ke baad nayi Auto entry nahi (Intraday 15:15 par band — itna kam samay = nuksaan ka khatra).", "INFO")
        return
    gap = float(s.get("reentry_gap_min", 5)) * 60
    runtime["need_conf"] = 0
    if gap > 0 and now_ts - runtime.get("last_exit_ts", 0.0) < gap:
        rc = int(s.get("recovery_conf", 75) or 75)
        runtime["need_conf"] = rc     # ⏳ gap ke beech sirf mazboot (recovery) trade
        if now_ts - runtime.get("gap_log", 0) > 120:
            runtime["gap_log"] = now_ts
            add_log(f"⏳ Pichhla trade abhi band hua — {int((gap - (now_ts - runtime['last_exit_ts'])) // 60) + 1} min tak sirf mazboot "
                    f"(Analyst {rc}%+) recovery trade, kamzor signal par intezaar.", "INFO")
    vs = vix_spike(s)
    if vs:
        if now_ts - runtime.get("vix_log", 0) > 600:
            runtime["vix_log"] = now_ts
            add_log(f"⚡ VIX 30 min me {vs}% uchhla — option premium bigde hue, nayi entry ruki.", "WARN")
        return
    if s.get("news_guard", True) and runtime["market_intel"]["sentiment"] == "HIGH_RISK":
        if runtime["tick_counter"] % 15 == 0:
            add_log(f"⚠️ VIX {runtime['market_intel'].get('india_vix')} (20+) — bahut tez halchal, nayi Auto entry ruki (Setting: News/VIX guard).", "WARN")
        return

    permitted = [b for b in brokers if b.get("trade_permission")]
    if not permitted and mode != "PAPER":
        if runtime["tick_counter"] % 15 == 0:
            add_log("LIVE ke liye kam se kam 1 Demat account ON karein.", "WARN")
        return

    if s.get("pyramid_on", True) and _try_pyramid_locked(s, brokers, mode, now_ts):
        return

    if s.get("analyst_mode", True):
        picks = pick_analyst_trades(s)
        if not picks:
            if now_ts - runtime.get("analyst_wait_log", 0) > 300:
                runtime["analyst_wait_log"] = now_ts
                sm = SMART["strategy"] if str(s.get("strategy_mode")) == "AUTO" and time.time() - SMART["at"] <= 600 else ""
                if sm == "ANALYST_EMA":
                    add_log("Smart AUTO (Analyst + EMA): Analyst ka saaf signal aur EMA trend ek saath nahi mile — trade nahi liya.", "INFO")
                elif sm and not sm.startswith("ANALYST"):
                    nm = STRATEGIES.get(sm, "WAIT — trade nahi").split(" (")[0].split(" —")[0] if sm != "WAIT" else "WAIT"
                    add_log(f"Smart AUTO ({nm}): abhi is strategy ka signal nahi — trade nahi liya.", "INFO")
                else:
                    add_log("Super Analyst: abhi koi saaf signal nahi (sab WAIT) — trade nahi liya. " + _wait_why("NIFTY"), "INFO")
            runtime["last_entry_ts"] = now_ts
            return
    else:
        symbol, lot, strat_name = pick_best_trade_opportunity(s)
        if not symbol:
            return
        inst, opt_side = infer_instrument_and_side(symbol)
        day_chg = float(runtime["tick_changes"].get(inst, 0.0))
        if abs(day_chg) < 0.05:
            return
        why = f"{inst} {'+' if day_chg >= 0 else ''}{day_chg:.2f}% {'upar' if opt_side == 'CE' else 'neeche'} → {'CALL' if opt_side == 'CE' else 'PUT'}"
        picks = [(symbol, lot, strat_name, opt_side, why)]

    # 🛡️ Risk-seema + total paisa: ek trade din ki Max Loss na kha jaye, aur sab trade milakar capital se zyada na ho.
    # Sabse mazboot signal fit na ho to agla saaf signal (aksar sasta index — NIFTY / SENSEX) try karo.
    room = _risk_room(s, total_pnl, runtime.get("profit_lock"))
    # Khule trade agar sab SL par kat jayein to jo aur jayega — wo bhi din ki Max Loss me se ghatao
    open_risk = sum(max(0.0, float(p.get("ltp") or _entry_px(p)) - float(p.get("sl_price") or 0)) * int(p.get("qty") or 0)
                    for p in runtime["open_positions"] if float(p.get("sl_price") or 0) > 0)
    room = round(min(room, abs(float(s.get("daily_max_loss", 500) or 500)) + float(total_pnl) - open_risk), 2)
    if early:
        room = round(room * 0.5, 2)   # ⚡ jaldi entry: shuru ki uthal-puthal — risk aadha
    inv_open = sum(_entry_px(p) * int(p.get("qty") or 0) for p in runtime["open_positions"])
    cap_total = (trade_capital(s, mode)[0] or 0) if mode == "LIVE" else max(1000.0, float(s.get("daily_capital", 5000.0)))
    chosen, skipped = None, []
    best_mode = bool(s.get("best_pick_auto", True))
    if best_mode:
        chosen, skipped = _best_pick(s, brokers, mode, picks, room, inv_open, cap_total, early)
    for symbol, lot, strat_name, opt_side, why in ([] if best_mode else picks):
        inst = symbol.split()[0]
        if early:
            dk = analyst_decision(inst) if s.get("analyst_mode", True) else {"dir": "WAIT", "conf": 0}
            if dk.get("dir") != ("BULL" if opt_side == "CE" else "BEAR") or not _early_ok(
                    dk["dir"], int(dk.get("conf") or 0), float(runtime["tick_changes"].get(inst) or 0), (ANALYST["idx"].get(inst) or {}).get("tech")):
                skipped.append(f"{inst}: jaldi entry ke liye kamzor (chahiye Analyst {EARLY_CONF}%+, din {EARLY_DAY_PCT}%+ usi disha, EMA saath)")
                continue
            why = f"{why} | ⚡ Jaldi entry ({now_ist().strftime('%H:%M')}): saaf disha, aadha risk"
        plan, err = build_entry(s, brokers, mode, symbol, lot, auto_lot=True)
        if err:
            skipped.append(f"{inst}: {err[:90]}")
            continue
        lot = plan["qty"]
        if plan.get("symbol"):
            symbol = plan["symbol"]
            why = f"{why} | 💰 {plan.get('note', '')}"
        same = [p for p in runtime["open_positions"] if str(p.get("symbol", "")).split()[:1] == symbol.split()[:1]
                and str(p.get("symbol", "")).split()[-1:] == symbol.split()[-1:]]
        if same:
            # Ek index me ek disha ka ek hi trade — dobara lena = ek hi daav par dugna paisa (lot sirf Pyramid niyam se badhega)
            skipped.append(f"{inst}: {'CALL' if symbol.endswith('CE') else 'PUT'} pehle se khula (dugna risk nahi)")
            continue

        def _alt(k, symbol=symbol, lot=lot):
            a = _otm_symbol(symbol, k)
            if not a:
                return None
            p2, e2 = _build_entry_one(s, brokers, mode, a, lot, auto_lot=True)
            return (a, p2) if p2 and p2["entry"] >= BUDGET_MIN_PREMIUM else None
        plan2, sym2, note = _fit_plan(s, symbol, plan, room, inv_open, cap_total, _alt)
        if not plan2:
            skipped.append(f"{inst}: {note}")
            continue
        if note:
            why = f"{why} | 🛡️ {note}"
        if skipped:
            why = f"{why} | ↪️ {', '.join(x.split(':')[0] for x in skipped)} chhoda (capital/risk/dugna) — agla saaf signal liya"
        chosen = (plan2, sym2, plan2["qty"], strat_name, opt_side, why)
        break
    if not chosen:
        runtime["last_entry_ts"] = now_ts
        if early and skipped and all("jaldi entry" in x or "pehle se khula" in x for x in skipped):
            if now_ts - runtime.get("early_log", 0) > 600:
                runtime["early_log"] = now_ts
                add_log(f"🕘 {first_entry} se pehle sirf mazboot trade — abhi koi itna saaf nahi (Analyst {EARLY_CONF}%+ aur bhav usi disha me chahiye).", "INFO")
            return
        if skipped and any(x.startswith("munafa andaza kam") for x in skipped):
            if now_ts - runtime.get("ev_log", 0) > 300:
                runtime["ev_log"] = now_ts
                add_log(f"🎯 Abhi koi trade munafe layak nahi — {[x for x in skipped if x.startswith('munafa andaza kam')][0]}. "
                        f"(Andazan munafa risk se bada aur jeet-haar ka hisaab plus me ho tabhi entry)", "INFO")
            return
        if skipped and all("pehle se khula" in x for x in skipped):
            dk_ = "|".join(sorted(str(p.get("id")) for p in runtime["open_positions"]))
            if runtime.get("dup_key") != dk_:   # ek khule trade par ek hi baar (har 5 min shor nahi)
                runtime["dup_key"] = dk_
                add_log(f"🔁 {skipped[0].split(':')[0]} me usi disha ka trade pehle se khula — dobara entry nahi (dugna risk). Pehla 3%+ munafe me + SL entry se upar aaye to doosri strike (pakke munafe jitne risk me) ya 📈 Pyramid.", "INFO")
            return
        if now_ts - runtime.get("risk_log", 0) > 300:
            runtime["risk_log"] = now_ts
            add_log(f"🛡️ Koi trade fit nahi hua — {' | '.join(skipped[:3])}. (1 trade ka SL nuksaan ≤ Max Loss ka "
                    f"{int(float(s.get('trade_risk_pct', 50)))}% aur bachi Max Loss ke andar; sab trade milakar ≤ capital ₹{round(cap_total)})", "INFO")
        return
    plan, symbol, lot, strat_name, opt_side, why = chosen
    acc_tag, ok = dispatch_order(mode, brokers, symbol, "BUY", lot, plan["entry"], product="MIS")
    runtime["last_entry_ts"] = now_ts
    if not ok:
        return
    runtime["open_positions"].append({
        "id": f"STD{int(time.time() * 1000)}",
        "mode": mode,
        "contract": plan["contract"],
        "expiry": plan["expiry"],
        "strategy": strat_name,
        "broker": acc_tag,
        "symbol": symbol,
        "side": "CALL" if opt_side == "CE" else "PUT",
        "why": why,
        "product": "MIS",
        "hold": "INTRADAY",
        "price_mode": plan["price_mode"],
        "ltp_ts": time.time(),
        "qty": lot,
        "entry_price": plan["entry"],
        "ltp": plan["entry"],
        "high_ltp": plan["entry"],
        "sl_price": plan["sl"],
        "target_price": plan["tgt"],
        "pnl": 0.0,
        "entry_time": now_ist().strftime("%H:%M:%S"),
        "open_ts": time.time(),
    })
    if mode == "LIVE":
        _live_after_entry_locked(runtime["open_positions"][-1], plan["entry"])
    persist_engine_state_locked()
    add_log(f"{'LIVE' if mode == 'LIVE' else 'PAPER'} BUY {'CALL' if opt_side == 'CE' else 'PUT'} [{acc_tag}] {symbol} x{lot} @ Rs.{plan['entry']} (asli bhav) | Kyon: {why}", "INFO")
    _tg_entry(runtime["open_positions"][-1])


def cloud_trading_loop():
    while True:
        time.sleep(1.0)
        runtime["engine_beat"] = time.time()
        try:
            with state_lock:
                step_engine_locked()
        except Exception as e:
            print(f"Trading loop error: {e}")


def _acquire_engine_lock():
    try:
        import fcntl
        fh = open(os.path.join(os.environ.get("TMPDIR", "/tmp"), "vajratrade_engine.lock"), "w")
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        app.config["_ENGINE_LOCK_FH"] = fh
        return True
    except ImportError:
        return True
    except OSError:
        return False


SCRIP_STATUS = {"ok": False, "msg": "Scrip master check shuru ho raha hai...", "at": "--", "loading": True}


def scrip_master_loop():
    warm = getattr(UniversalBrokerEngine, "warm_scrip_master", None)
    loaded_day = ""
    while callable(warm):
        wait = 120
        try:
            today = now_ist().strftime("%Y-%m-%d")
            kotak = [
                b for b in db_get("brokers", [])
                if b.get("trade_permission") and str(b.get("broker_type", "")).upper() == "KOTAK_NEO"
            ]
            if not kotak:
                SCRIP_STATUS.update(ok=False, msg="Kotak demat ON nahi hai (LIVE ke liye zaroori).", at="--", loading=False)
            elif loaded_day != today:
                SCRIP_STATUS.update(ok=False, msg="Kotak scrip master load ho raha hai...", at=now_ist().strftime("%H:%M:%S"), loading=True)
                res = warm(decrypt_broker(kotak[0]))
                ok = bool(res.get("ok"))
                SCRIP_STATUS.update(ok=ok, msg="Kotak " + str(res.get("msg", "")), at=now_ist().strftime("%H:%M:%S"), loading=False)
                with state_lock:
                    add_log(SCRIP_STATUS["msg"], "SUCCESS" if ok else "WARN")
                if ok:
                    loaded_day = today
                else:
                    wait = 900
        except Exception as e:
            SCRIP_STATUS.update(ok=False, msg=f"Kotak scrip error: {str(e)[:80]}", at=now_ist().strftime("%H:%M:%S"), loading=False)
            wait = 900
        time.sleep(wait)


# Background kaam (feed, watchdog, engine, scrip) import par NAHI, balki asli worker process me
# pehli request par shuru hote hain. Gunicorn --preload / fork me threads naye process me nahi jaate —
# isi wajah se pehle feed "Step: yahoo" par jam jata tha aur watchdog bhi nahi chalta tha.
ENGINE_OWNER = False
_BG = {"pid": None, "threads": {}}
_bg_lock = threading.Lock()


def _kotak_broker_for_feed():
    for b in db_get("brokers", []):
        if b.get("trade_permission") and str(b.get("broker_type", "")).upper() == "KOTAK_NEO":
            return decrypt_broker(b)
    return None


LOCK_WATCH = {"last": "", "at": ""}


def lock_watchdog_loop():
    """🔒 Lock pehredaar: engine/data lock 20s+ pakda rahe to us thread ki poori line-dar-line jagah Render log me (print) +
    app log me. Agli baar atkav ho to turant pata chale kaunsa kaam atka."""
    import sys
    import traceback
    while True:
        time.sleep(5)
        for lk in (state_lock, _db_lock):
            try:
                own, since = lk.owner, lk.since
                if own and not lk.dumped and time.time() - since > 20:
                    lk.dumped = True
                    fr = sys._current_frames().get(own)
                    st = "".join(traceback.format_stack(fr)[-8:]) if fr else "(stack nahi mila)"
                    msg = f"🔒 LOCK ATKA: '{lk.name}' lock {int(time.time() - since)}s se pakda hai. Jagah:\n{st}"
                    print(msg, flush=True)
                    LOCK_WATCH.update(last=msg[:1500], at=now_ist().strftime("%H:%M:%S"))
                    runtime["logs"].insert(0, {"time": now_ist().strftime("%H:%M:%S"), "level": "ERROR",
                                               "msg": f"🔒 '{lk.name}' lock {int(time.time() - since)}s se atka — Render log me jagah likhi hai"})
            except Exception:
                pass


def ensure_background_threads():
    global ENGINE_OWNER
    pid = os.getpid()
    if _BG["pid"] == pid:
        return
    with _bg_lock:
        if _BG["pid"] == pid:
            return
        _BG["pid"] = pid
        ENGINE_OWNER = _acquire_engine_lock()
        if not ENGINE_OWNER:
            print("Engine lock dusre worker ke paas hai — is worker me trading loop band. Render par --workers 1 rakhein.")
            return
        FEED_GEN["n"] += 1
        FEED_DIAG.update(stage="start", beat=time.time(), yahoo="--", nse="--")
        for name, fn, args in (("scrip", scrip_master_loop, ()), ("feed", real_market_data_loop, (FEED_GEN["n"],)),
                               ("watchdog", feed_watchdog_loop, ()), ("engine", cloud_trading_loop, ()),
                               ("analyst", analyst_loop, ()), ("liveidx", live_index_loop, ()), ("alerts", alert_loop, ()), ("smart", smart_loop, ()),
                               ("risk", risk_loop, ()), ("liveguard", live_guard_loop, ()), ("giftlab", gift_lab_loop, ()),
                               ("lockwatch", lock_watchdog_loop, ())):
            t = threading.Thread(target=fn, args=args, daemon=True, name=f"vt-{name}")
            t.start()
            _BG["threads"][name] = t
        if KotakFeed is not None:
            KotakFeed.start(_kotak_broker_for_feed, lambda: is_market_session(db_get("settings", DEFAULT_SETTINGS))[0])
        _safe_log(f"Background engine chalu (worker pid {pid}): feed, watchdog, auto-engine.", "SUCCESS")


# ---------------------------------------------------------------- SECURITY MIDDLEWARE
_rate = {}
_rate_lock = threading.Lock()


def rate_limited(bucket, limit, window):
    ip = (request.headers.get("X-Forwarded-For", request.remote_addr or "?").split(",")[0]).strip()
    key, now = f"{bucket}:{ip}", time.time()
    with _rate_lock:
        hits = [t for t in _rate.get(key, []) if now - t < window]
        if len(hits) >= limit:
            _rate[key] = hits
            return True
        hits.append(now)
        _rate[key] = hits
        if len(_rate) > 5000:
            _rate.clear()
    return False


@app.before_request
def _start_bg():
    ensure_background_threads()


@app.before_request
def security_guard():
    if request.method in ("POST", "PUT", "DELETE", "PATCH") and request.path.startswith("/api/"):
        if request.headers.get("X-Requested-With") != "VajraTrade":
            return jsonify({"error": "Blocked: invalid request origin."}), 403
        if rate_limited("api_write", 60, 60):
            return jsonify({"error": "Bahut zyada requests. 1 minute ruk kar try karein."}), 429


@app.after_request
def security_headers(resp):
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["X-Frame-Options"] = "DENY"
    resp.headers["Referrer-Policy"] = "no-referrer"
    resp.headers["Permissions-Policy"] = "camera=(), microphone=(), geolocation=()"
    if request.is_secure or request.headers.get("X-Forwarded-Proto") == "https":
        resp.headers["Strict-Transport-Security"] = "max-age=31536000"
    if request.path.startswith("/api/"):
        resp.headers["Cache-Control"] = "no-store"
    else:
        # Page ko phone/APK purana cache na kare — naya code deploy hote hi app me aaye
        if resp.mimetype == "text/html":
            resp.headers["Cache-Control"] = "no-cache, must-revalidate"
        resp.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self' 'unsafe-inline' https://unpkg.com; "
            "style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; "
            "frame-ancestors 'none'; base-uri 'self'; form-action 'self'"
        )
    return resp


def require_auth():
    return bool(session.get("authenticated"))


def auth_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not require_auth():
            return jsonify({"error": "Unauthorized"}), 401
        return fn(*args, **kwargs)
    return wrapper


def fast_api_response(ttl_seconds=1.0):
    def decorator(fn):
        cache = {}
        lock = threading.Lock()

        @wraps(fn)
        def wrapper(*args, **kwargs):
            key = f"{request.path}?{request.query_string.decode('utf-8', errors='ignore')}"
            now = time.time()
            with lock:
                hit = cache.get(key)
            if hit and now - hit[1] < ttl_seconds:
                body, status = hit[0], 200
                cache_state = "HIT"
            else:
                resp = make_response(fn(*args, **kwargs))
                if resp.status_code != 200:
                    return resp
                body, status, cache_state = resp.get_data(), resp.status_code, "MISS"
                with lock:
                    cache[key] = (body, now)
            out = make_response(body, status)
            out.headers["Content-Type"] = "application/json"
            if len(body) > 1024 and "gzip" in request.headers.get("Accept-Encoding", ""):
                out.set_data(gzip.compress(body, compresslevel=5))
                out.headers["Content-Encoding"] = "gzip"
                out.headers["Vary"] = "Accept-Encoding"
            out.headers["X-Cache"] = cache_state
            return out
        return wrapper
    return decorator


def start_session(name=None):
    session.clear()
    session.permanent = True
    session["authenticated"] = True
    session["login_ts"] = int(time.time())


# ---------------------------------------------------------------- ROUTES
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/ping", methods=["GET"])
def ping():
    # /ping kabhi nahi atakta: engine busy ho to 2s baad bhi jawab (pehle lock ka intezaar me poora server atak jaata)
    if not state_lock.acquire(timeout=2):
        return jsonify({"status": "BUSY", "ist": now_ist().strftime("%H:%M:%S"), "version": APP_VERSION,
                        "lock_s": int(time.time() - state_lock.since) if state_lock.owner else 0})
    try:
        if ENGINE_OWNER and runtime["auto_armed"] and (time.time() - runtime.get("last_tick_ts", 0.0) >= 1.2):
            step_engine_locked()
    except Exception:
        pass
    finally:
        state_lock.release()
    return jsonify({"status": "ALIVE", "ist": now_ist().strftime("%H:%M:%S"), "version": APP_VERSION})


@app.route("/api/market/refresh", methods=["POST"])
@auth_required
def api_market_refresh():
    try:
        if time.time() - runtime.get("last_market_fetch_ts", 0.0) < 4:
            return jsonify({"ok": True, "source": runtime.get("market_source"), "ticks": runtime["ticks"], "cached": True})
        ticks, src = sync_market_data_once(include_news=False)
        return jsonify({"ok": True, "source": src, "ticks": ticks, "updated_at": now_ist().strftime("%H:%M:%S")})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)[:80]}), 500


@app.route("/api/auth/send-otp", methods=["POST"])
def api_send_otp():
    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not (bot_token and chat_id):
        return jsonify({"error": "Telegram Bot Token ya Chat ID Render par set nahi hai."}), 400
    if time.time() - _otp_store.get("last_sent", 0) < 60 or rate_limited("otp_send", 5, 3600):
        return jsonify({"error": "OTP abhi bheja gaya hai. 1 minute baad dobara try karein."}), 429
    code = f"{secrets.randbelow(900000) + 100000}"
    _otp_store.update({"code": code, "expires": time.time() + 300, "attempts": 0, "last_sent": time.time()})
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            json={"chat_id": chat_id, "text": f"🔐 VajraTrade Pro Login OTP: {code}\n(Valid for 5 minutes. Kisi ko na batayein.)"},
            timeout=8,
        )
        if r.status_code == 200:
            return jsonify({"status": "OK", "msg": "Telegram par 6-digit OTP bhej diya gaya hai!"})
        return jsonify({"error": f"Telegram error: {r.status_code}"}), 500
    except Exception as e:
        return jsonify({"error": str(e)[:80]}), 500


@app.route("/api/auth/verify-otp", methods=["POST"])
def api_verify_otp():
    if rate_limited("otp_verify", 10, 300):
        return jsonify({"error": "Bahut zyada koshish. 5 minute baad try karein."}), 429
    otp = str((request.json or {}).get("otp", "")).strip()
    if not _otp_store["code"] or time.time() > _otp_store["expires"]:
        return jsonify({"error": "OTP expire ho gaya hai. Dobara Send OTP karein."}), 401
    if _otp_store.get("attempts", 0) >= 5:
        _otp_store["code"] = None
        return jsonify({"error": "Too many wrong OTP attempts. Naya OTP bhejein."}), 429
    if hmac.compare_digest(otp, _otp_store["code"]):
        _otp_store["code"], _otp_store["attempts"] = None, 0
        start_session()
        return jsonify({"status": "OK"})
    _otp_store["attempts"] = _otp_store.get("attempts", 0) + 1
    return jsonify({"error": f"Galat OTP ({_otp_store['attempts']}/5)! Dobara check karein."}), 401


@app.route("/api/chart", methods=["GET"])
@auth_required
@fast_api_response(ttl_seconds=3.0)
def api_chart():
    sym = request.args.get("symbol", "NIFTY").upper().strip()[:30]
    interval = request.args.get("interval", "5m")
    range_map = {"1m": "1d", "5m": "5d", "15m": "5d", "1h": "1mo", "1d": "6mo"}
    if interval not in range_map:
        interval = "5m"
    if sym == "GIFT":
        step_sec = {"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "1d": 86400}[interval]
        buckets = {}
        for ts, px in GIFT_HIST:
            b = (ts + 19800) // step_sec * step_sec  # IST me candle
            c = buckets.get(b)
            if c is None:
                buckets[b] = {"time": b, "open": px, "high": px, "low": px, "close": px}
            else:
                c["high"], c["low"], c["close"] = max(c["high"], px), min(c["low"], px), px
        candles = [buckets[k] for k in sorted(buckets)][-300:]
        if len(candles) < 2:
            return jsonify({"ok": False, "error": "GIFT NIFTY ka chart data abhi jama ho raha hai (app har minute bhav le raha hai). Thodi der baad dekhein."})
        return jsonify({"ok": True, "symbol": "GIFT", "candles": candles, "synthetic": False,
                        "note": "GIFT candles app ke apne 1-minute data se (NSE IX, 5-10 min deri ho sakti hai)"})
    ysym = requests.utils.quote(map_yahoo_symbol(sym), safe="")

    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        try:
            r = _http.get(f"https://{host}/v8/finance/chart/{ysym}?interval={interval}&range={range_map[interval]}", timeout=6)
            if r.status_code == 200:
                data = r.json()["chart"]["result"][0]
                ts = data.get("timestamp", []) or []
                q = data["indicators"]["quote"][0]
                candles = []
                for i, t in enumerate(ts):
                    o, h, l, c = q["open"][i], q["high"][i], q["low"][i], q["close"][i]
                    if None in (o, h, l, c):
                        continue
                    candles.append({"time": int(t) + 19800, "open": round(o, 2), "high": round(h, 2), "low": round(l, 2), "close": round(c, 2)})
                if candles:
                    return jsonify({"ok": True, "symbol": sym, "candles": candles, "synthetic": False})
        except Exception:
            continue

    return jsonify({"ok": False, "error": f"{sym} ka chart data abhi nahi mila (Yahoo/NSE). Thodi der baad dobara kholein — nakli candle nahi dikhate."})


@app.route("/api/auth/state", methods=["GET"])
def api_auth_state():
    auth = db_get("auth", {"registered": False})
    tg_ready = bool(os.environ.get("TELEGRAM_BOT_TOKEN") and os.environ.get("TELEGRAM_CHAT_ID"))
    return jsonify({
        "registered": bool(auth.get("registered")),
        "authenticated": require_auth(),
        "name": auth.get("name", "") if require_auth() else "",
        "telegram_otp": tg_ready,
        "version": APP_VERSION,
    })


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    if rate_limited("register", 5, 3600):
        return jsonify({"error": "Bahut zyada koshish. Baad me try karein."}), 429
    auth = db_get("auth", {"registered": False})
    if auth.get("registered"):
        return jsonify({"error": "Account pehle se bana hua hai. Login karein."}), 403
    d = request.json or {}
    lid, pin = str(d.get("loginId", "")).strip()[:40], str(d.get("pin", "")).strip()
    if not lid or not re.fullmatch(r"\d{4,8}", pin):
        return jsonify({"error": "Login ID aur 4-8 digit PIN (sirf number) daalein."}), 400
    db_set("auth", {
        "registered": True,
        "name": (str(d.get("name", "")).strip() or "Trader")[:40],
        "loginId": lid,
        "pinHash": hash_pin(pin),
        "failedAttempts": 0,
        "lockUntil": 0,
    })
    start_session()
    return jsonify({"status": "OK"})


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    if rate_limited("login", 10, 300):
        return jsonify({"error": "Bahut zyada koshish. 5 minute baad try karein."}), 429
    auth = db_get("auth", {"registered": False})
    if not auth.get("registered"):
        return jsonify({"error": "No account registered yet. Tap Register."}), 400
    now = time.time()
    if auth.get("lockUntil", 0) > now:
        return jsonify({"error": f"Locked for {int(auth['lockUntil'] - now)}s."}), 403
    d = request.json or {}
    id_ok = hmac.compare_digest(str(d.get("loginId", "")).strip().lower(), str(auth.get("loginId", "")).lower())
    pin_ok = verify_pin(str(d.get("pin", "")).strip(), auth.get("pinHash", ""))
    if id_ok and pin_ok:
        if needs_rehash(auth.get("pinHash")):
            auth["pinHash"] = hash_pin(str(d.get("pin", "")).strip())
        auth["failedAttempts"], auth["lockUntil"] = 0, 0
        db_set("auth", auth)
        start_session()
        return jsonify({"status": "OK"})
    auth["failedAttempts"] = auth.get("failedAttempts", 0) + 1
    if auth["failedAttempts"] >= 5:
        auth["lockUntil"] = now + min(3600, 60 * (2 ** (auth["failedAttempts"] - 5)))
    db_set("auth", auth)
    return jsonify({"error": f"Invalid ID or PIN ({auth['failedAttempts']}/5)."}), 401


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"status": "OK"})


@app.route("/api/status", methods=["GET"])
@auth_required
@fast_api_response(ttl_seconds=1.0)
def api_status():
    # Engine 8s+ busy/atka ho to saaf jawab (pehle request hamesha ke liye atak jaati)
    if not state_lock.acquire(timeout=8):
        return jsonify({"error": "Engine abhi busy hai — 10 second baad phir", "busy": True,
                        "lock_s": int(time.time() - state_lock.since) if state_lock.owner else 0}), 503
    try:
        if ENGINE_OWNER and time.time() - runtime.get("last_tick_ts", 0.0) >= 1.2:
            try:
                step_engine_locked()
            except Exception as e:
                print(f"Watchdog tick error: {e}")
        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        closed_all = db_get("closed_trades", [])
        es = eff_settings(s)
        eff_sl, eff_tgt, eff_tsl = get_effective_risk(es)
        kotak_active = any(
            b.get("trade_permission") and str(b.get("broker_type", "")).upper() == "KOTAK_NEO"
            for b in brokers
        )
        kotak_verified = any(
            b.get("trade_permission") and str(b.get("broker_type", "")).upper() == "KOTAK_NEO" and b.get("verified")
            for b in brokers
        )
        last_fetch = runtime.get("last_market_fetch_ts") or 0.0
        feed_age = int(time.time() - (last_fetch if last_fetch > 0 else APP_START_TS))
        return jsonify({
            "version": APP_VERSION,
            "engine_owner": ENGINE_OWNER,
            "auto_armed": runtime["auto_armed"],
            "running": runtime["running"],
            "status_text": runtime["status_text"],
            "server_time": now_ist().strftime("%H:%M:%S"),
            "realized_pnl": runtime["realized_pnl"],
            "unrealized_pnl": runtime["unrealized_pnl"],
            "total_pnl": round(runtime["realized_pnl"] + runtime["unrealized_pnl"], 2),
            "open_positions": runtime["open_positions"],
            "recent_closed": closed_all[:8],
            "closed_trades": closed_all[:30],
            "logs": runtime["logs"][:40],
            "ticks": runtime["ticks"],
            "tick_changes": runtime["tick_changes"],
            "prev_close": runtime.get("prev_close") or {},
            "market_source": runtime.get("market_source", "LIVE"),
            "feed_age_sec": feed_age,
            "market_intel": runtime["market_intel"],
            "effective_risk": {"sl": eff_sl, "tgt": eff_tgt, "tsl": eff_tsl, "agent": bool(es.get("_risk_agent")),
                               "max_loss": float(es.get("daily_max_loss", 500)), "max_loss_user": float(s.get("daily_max_loss", 500)),
                               "profit_tgt": float(es.get("daily_profit_target", 1500)),
                               "profit_tgt_user": float(s.get("daily_profit_target", 1500)),
                               "profit_lock": runtime.get("profit_lock"), "profit_peak": runtime.get("profit_peak")},
            "guard": {"day_lock": _day_locked(), "day_peak": round(float(runtime.get("day_peak") or 0), 2),
                      "giveback": float(s.get("day_giveback_pct", 40)), "on": bool(s.get("profit_guard_on", True)),
                      "stop": runtime.get("guard_stop") or "",
                      "room": _risk_room(es, round(runtime["realized_pnl"] + runtime["unrealized_pnl"], 2), runtime.get("profit_lock")),
                      "data_blocks": _DATA_AGENT["blocks"] if s.get("data_agent_on", True) else {}, "data_stats": _DATA_AGENT["stats"],
                      "tg": {"ok": TG_GUARD["ok"], "why": TG_GUARD["why"]}},
            "risk_agent": {"on": bool(s.get("risk_agent_on", True)), "active": bool(es.get("_risk_agent")), "regime": RISK_AGENT["regime"],
                           "why": RISK_AGENT["why"], "vals": RISK_AGENT["vals"],
                           "age": int(time.time() - RISK_AGENT["at"]) if RISK_AGENT["at"] else None},
            "settings": s,
            "brokers": [public_broker(b) for b in brokers],
            "encryption": "ON" if _fernet else "OFF (requirements.txt me cryptography daalein)",
            "scrip_status": dict(SCRIP_STATUS),
            "kotak_live": {
                "active": kotak_active,
                "verified": kotak_verified,
                "scrip_ok": bool(SCRIP_STATUS.get("ok")),
                "scrip_msg": SCRIP_STATUS.get("msg", "--"),
            },
            "feed_diag": {"yahoo": FEED_DIAG.get("yahoo"), "nse": FEED_DIAG.get("nse"),
                          "stage": FEED_DIAG.get("stage"), "restarts": FEED_DIAG.get("restarts", 0)},
            "market_open": is_market_session(s)[0],
            "pcr": (ANALYST["idx"].get("NIFTY") or {}).get("pcr"),
            "funds": {"net": FUNDS.get("net"), "msg": FUNDS.get("msg"),
                      "live_cap": (trade_capital(s, "LIVE")[0] if FUNDS.get("net") is not None else None),
                      "fresh": FUNDS.get("net") is not None and time.time() - float(FUNDS.get("ok_at", 0)) < 900},
            "nifty_frozen_sec": int(min(price_frozen_secs("NIFTY"), 999999)),
            "gift": {"ltp": GIFT["ltp"], "pct": GIFT["pct"], "chg": GIFT["chg"], "ts": GIFT["ts"], "msg": GIFT["msg"],
                     "nifty_ref": _gift_nifty_ref(),
                     "fresh": bool(GIFT["ltp"]) and time.time() - GIFT["at"] < 1200},
            "live_idx": LIVE_IDX["ticks"] if time.time() - LIVE_IDX["at"] < 15 else {},
            "ws": ({"state": KotakFeed.status.get("state"), "msg": KotakFeed.status.get("msg"), "ticks": KotakFeed.status.get("ticks", 0),
                    "age": int(time.time() - KotakFeed.status["last"]) if KotakFeed.status.get("last") else None} if KotakFeed is not None else None),
            "alert_events": ALERT_EVENTS[-5:],
            "smart": {"strategy": SMART["strategy"], "regime": SMART["regime"], "why": SMART["why"],
                      "age": int(time.time() - SMART["at"]) if SMART["at"] else None, "bt": SMART["bt"]},
            "live_idx_msg": LIVE_IDX["msg"],
        })
    finally:
        state_lock.release()


@app.route("/api/manual/order", methods=["POST"])
@auth_required
def api_manual_order():
    d = request.json or {}
    inst = str(d.get("instrument", "NIFTY")).strip().upper()
    opt_type = str(d.get("side", "CE")).strip().upper()
    if inst not in LOT_MAP or opt_type not in ("CE", "PE"):
        return jsonify({"error": "Galat instrument ya side."}), 400
    product = str(d.get("product", "MIS")).strip().upper()
    if product not in ("MIS", "NRML"):
        return jsonify({"error": "Product Intraday (MIS) ya Overnight (NRML) chunein."}), 400
    try:
        qty = int(d.get("qty") or LOT_MAP[inst])
        want_strike = int(d.get("strike") or 0)
    except (TypeError, ValueError):
        return jsonify({"error": "Quantity / strike number honi chahiye."}), 400
    if qty < 1 or qty > LOT_MAP[inst] * 20:
        return jsonify({"error": f"Quantity 1 se {LOT_MAP[inst] * 20} ke beech rakhein."}), 400
    if db_get("settings", DEFAULT_SETTINGS).get("mode") != "LIVE" and qty % LOT_MAP[inst] != 0:
        return jsonify({"error": f"{inst} ki quantity {LOT_MAP[inst]} ke multiple me honi chahiye (1 lot = {LOT_MAP[inst]})."}), 400

    with state_lock:
        now_ts = time.time()
        dup_key = f"{inst}|{opt_type}|{qty}|{want_strike}|{product}"
        if runtime.get("last_manual_key") == dup_key and now_ts - runtime.get("last_manual_ts", 0) < 5:
            return jsonify({"error": "Same order abhi-abhi laga hai. Double order se bachne ke liye 5 second rukein."}), 429
        runtime["last_manual_key"], runtime["last_manual_ts"] = dup_key, now_ts
        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        mode = s.get("mode", "PAPER")
        if mode == "LIVE":
            is_open, why = is_market_session(s)
            if not is_open:
                return jsonify({"error": f"Market abhi band hai ({why}). LIVE order nahi lagega."}), 400
        spot = runtime["ticks"].get(inst) or 0
        if spot <= 0:
            return jsonify({"error": "Spot price nahi mila. Refresh karein."}), 400
        step = STEP_MAP[inst]
        atm = int(round(spot / step) * step)
        strike = want_strike or atm
        if strike % step != 0 or abs(strike - atm) > step * 25:
            return jsonify({"error": f"Strike {strike} galat hai (ATM {atm} ke aas-paas, {step} ke step me chunein)."}), 400
        symbol = f"{inst} {strike} {opt_type}"

        plan, err = build_entry(s, brokers, mode, symbol, qty)
        if err:
            add_log(err, "WARN")
            return jsonify({"error": err}), 400
        acc_tag, ok = dispatch_order(mode, brokers, symbol, "BUY", qty, plan["entry"], product=product)
        if not acc_tag:
            return jsonify({"error": "LIVE trade ke liye koi Demat account ON nahi hai."}), 400
        if not ok:
            return jsonify({"error": f"Broker ne order reject kiya: {acc_tag}"}), 502

        runtime["open_positions"].insert(0, {
            "id": f"MAN{int(time.time() * 1000)}",
            "mode": mode,
            "contract": plan["contract"],
            "expiry": plan["expiry"],
            "strategy": "Manual Order",
            "broker": acc_tag,
            "symbol": symbol,
            "side": "CALL" if opt_type == "CE" else "PUT",
            "why": f"Manual • {'Overnight (NRML)' if product == 'NRML' else 'Intraday (MIS)'}",
            "product": product,
            "hold": "OVERNIGHT" if product == "NRML" else "INTRADAY",
            "price_mode": plan["price_mode"],
            "ltp_ts": time.time(),
            "qty": qty,
            "entry_price": plan["entry"],
            "ltp": plan["entry"],
            "high_ltp": plan["entry"],
            "sl_price": plan["sl"],
            "target_price": plan["tgt"],
            "pnl": 0.0,
            "entry_time": now_ist().strftime("%H:%M:%S"),
            "open_ts": time.time(),
        })
        if mode == "LIVE":
            _live_after_entry_locked(runtime["open_positions"][0], plan["entry"])
        persist_engine_state_locked()
        add_log(f"MANUAL BUY {'CALL' if opt_type == 'CE' else 'PUT'} [{acc_tag}] {symbol} x{qty} @ Rs.{plan['entry']} | {'OVERNIGHT' if product == 'NRML' else 'INTRADAY'} | SL: Rs.{plan['sl']}", "SUCCESS")
        _tg_entry(runtime["open_positions"][0], "MANUAL")   # manual trade list me sabse upar (insert 0) judta hai
        return jsonify({"status": "OK", "symbol": symbol, "entry": plan["entry"]})


_chain_cache = {}


@app.route("/api/option-chain", methods=["GET"])
@auth_required
def api_option_chain():
    """Asli option chain (Kotak LTP). Kotak na ho to saaf error — nakli daam kabhi nahi."""
    inst = str(request.args.get("inst", "NIFTY")).strip().upper()
    if inst not in LOT_MAP:
        return jsonify({"ok": False, "error": "Galat index."}), 400
    try:
        n = max(3, min(10, int(request.args.get("n", 6))))
    except (TypeError, ValueError):
        n = 6
    hit = _chain_cache.get((inst, n))
    if hit and time.time() - hit[0] < 1.5:
        return jsonify(hit[1])
    spot = float(_idx_now(inst) or 0)   # ⚡ Kotak live index (websocket) — warna aam feed
    if spot <= 0:
        return jsonify({"ok": False, "error": "Spot bhav nahi mila. Sync Feed karein."}), 400
    step = STEP_MAP[inst]
    atm = int(round(spot / step) * step)
    kotak = [decrypt_broker(b) for b in db_get("brokers", []) if b.get("trade_permission")
             and str(b.get("broker_type", "")).upper() == "KOTAK_NEO"]
    strikes = [atm + i * step for i in range(-n, n + 1)]
    ltps, src, note = {}, "--", ""
    if kotak and SCRIP_STATUS.get("ok"):
        syms = [f"{inst} {k} {t}" for k in strikes for t in ("CE", "PE")]
        fn = getattr(UniversalBrokerEngine, "get_ltp_many", None)
        try:
            ltps = fn(kotak[0], syms) if callable(fn) else {}
        except Exception:
            ltps = {}
        if ltps:
            src = "KOTAK (asli, live)"
    else:
        note = "Kotak ON + Scrip ✅ nahi — order nahi lagega"
    nse = {r["k"]: r for r in ((ANALYST["idx"].get(inst) or {}).get("chain") or [])}
    nse_age = int(time.time() - (ANALYST["idx"].get(inst) or {}).get("at", 0)) if nse else None
    if not ltps and nse:
        src = f"NSE ({nse_age // 60} min purana)"
        note = note or "Kotak ka live bhav abhi nahi mila — NSE ka bhav dikh raha hai; order ke waqt Kotak ka asli bhav lagega"
    first = live_contract(f"{inst} {atm} CE") or {}
    same_exp = _same_expiry(first.get("expiry"), (ANALYST["idx"].get(inst) or {}).get("expiry"))
    rows = []
    for k in strikes:
        nr = nse.get(k) or {}
        row = {"strike": k,
               "ce": ltps.get(f"{inst} {k} CE") or (None if ltps else nr.get("ce")),
               "pe": ltps.get(f"{inst} {k} PE") or (None if ltps else nr.get("pe")),
               "ce_oi": nr.get("ce_oi"), "pe_oi": nr.get("pe_oi")}
        if same_exp:   # 📅 sirf jab NSE aur Kotak ki expiry ek ho — warna doosre contract ka close lag jaata
            for leg in ("ce", "pe"):
                pc, v = nr.get(leg + "_pc"), row[leg]
                if pc and v:
                    row[leg + "_chg"] = round(float(v) - pc, 2)
                    row[leg + "_pct"] = round((float(v) - pc) / pc * 100.0, 2)
        rows.append(row)
    if not any(r["ce"] or r["pe"] for r in rows):
        return jsonify({"ok": False, "error": "Option bhav na Kotak se mila na NSE se. Market band ho to Kotak kabhi bhav nahi deta — thodi der baad try karein."}), 502
    res = {"ok": True, "inst": inst, "spot": round(spot, 2), "atm": atm, "step": step, "lot": first.get("lot") or LOT_MAP[inst],
           "expiry": first.get("expiry") or (ANALYST["idx"].get(inst) or {}).get("expiry", "--"), "rows": rows,
           "at": now_ist().strftime("%H:%M:%S"), "src": src, "note": note,
           "market_open": is_market_session(db_get("settings", DEFAULT_SETTINGS))[0]}
    _chain_cache[(inst, n)] = (time.time(), res)
    return jsonify(res)


@app.route("/api/analyst", methods=["GET"])
@auth_required
def api_analyst():
    return jsonify({"ok": True, **analyst_snapshot()})


APP_FEATURES = (
    "Auto trading (Intraday MIS) — Super Analyst signal par; PAPER (Kotak ke asli bhav) aur LIVE (Kotak Neo)",
    "Manual order: ATM CALL/PUT ya Option Chain se strike; Intraday/Overnight; lot me qty",
    "Fetchers: Yahoo index bhav, NSE indices, GIFT NIFTY (NSE IX), India VIX, Nasdaq, Crude, USD/INR, Google News",
    "Super Analyst: NSE option chain (PCR, Max Pain, max OI Support/Resistance, OI change, ATM IV), FII/DII, EMA 9/21 + RSI 14 (5m)",
    "Signal Scoreboard: har signal ka 15-min hit-rate asli bhav par; weight usi se",
    "Heavyweights tracker, Opening Range Breakout, Advance/Decline breadth, Sector sath (NIFTY-BANKNIFTY), Multi-timeframe 15m/1h, Asian markets (signals)",
    "IV history jama ho rahi hai (20 din baad IV Rank)",
    "Expiry-day cutoff guard, Bid-Ask spread guard, Kotak fund pre-check (LIVE)",
    "Cooling-off (lagatar nuksaan par Auto rok), VIX spike guard, ATM straddle decay (sideways din) guard",
    "Stale feed watchdog: ruka bhav 5 min = entry band, feed 90s purana = rok, LIVE me LTP na mile to chetavni",
    "Day Range Exhaustion guard (ausat chaal ka 85% = entry nahi), LIVE Slippage guard (2 baar >3% = auto band), Aakhri entry 14:45;",
    "Kotak live tick feed (websocket): index + option LTP har tick; Price Alerts; Strategy Bot (ANALYST/ANALYST_EMA/ORB/EMA_CROSS/RSI_REV) + 60-din backtest; Screener card",
    "Option chain me OI ±10 strikes (multi-strike OI change) pehle se",
    "MANA — dobara mat sujhao: VWAP/VWAP bands (NSE index ka volume hota hi nahi)",
    "MANA — dobara mat sujhao: Economic calendar / RBI-Fed event API (free bharose layak source nahi)",
    "MANA — dobara mat sujhao: paid tips ya login wale broker/app data ko scrape karna",
    "BAAD ME (asli trade data ke baad): ATR trailing SL, Option Greeks, VIX-based lot size, IV vs HV",
    "Risk: SL %, Target %, Trailing SL, Breakeven/Profit lock, Daily target, Max-loss kill-switch, max open trades, VIX/News guard",
    "Safety: ruke bhav par entry band, market close par Intraday square-off, double-order rok, PIN for LIVE",
    "AI: health audit + deep code audit (Gemini), Auto-Commit GitHub, Market View",
    "UI: ticker, chart (lightweight-charts), PCR meter, trade detail, logs, Telegram OTP login",
)


@app.route("/api/agent/market-view", methods=["POST"])
@auth_required
def api_agent_market_view():
    if rate_limited("ai_market", 6, 300):
        return jsonify({"ok": False, "error": "5 minute me max 6 baar (free quota bachane ke liye)."}), 429
    snap = analyst_snapshot()
    with state_lock:
        ctx = {"ticks": dict(runtime["ticks"]), "chg": dict(runtime["tick_changes"]),
               "vix": runtime["market_intel"].get("india_vix"), "gift": GIFT.get("ltp"),
               "news": [n["title"] for n in runtime["market_intel"].get("news_list", [])[:6]]}
    res = VajraMultiRoleAgent.market_view({**ctx, "analyst": snap})
    return jsonify(res)


@app.route("/api/agent/feature-advisor", methods=["POST"])
@auth_required
def api_agent_feature_advisor():
    if rate_limited("ai_feature", 4, 600):
        return jsonify({"ok": False, "error": "10 minute me max 4 baar."}), 429
    snap = analyst_snapshot()
    res = VajraMultiRoleAgent.feature_advisor({"features": list(APP_FEATURES), "scoreboard": snap.get("scoreboard"),
                                               "analyst_msg": snap.get("msg"), "version": APP_VERSION})
    return jsonify(res)


@app.route("/api/engine/auto-mode", methods=["POST"])
@auth_required
def api_auto_mode():
    enable = bool((request.json or {}).get("enable"))
    with state_lock:
        dl = _day_locked()
        if enable and dl:
            return jsonify({"error": f"🔐 Aaj ka din band hai: {dl}. Auto kal phir chalega (PAPER aur LIVE dono). Manual trade khula hai.",
                            "auto_armed": False}), 400
        runtime["auto_armed"] = enable
        if enable and runtime["status_text"] in ("TARGET_HIT", "KILL_SWITCH", "MARKET_CLOSED"):
            runtime["status_text"] = "STOPPED"
        if not enable:
            runtime["running"] = False
            runtime["status_text"] = "STOPPED"
        persist_engine_state_locked()
        add_log("AUTO-MODE ARMED (ON)." if enable else "AUTO-MODE STOPPED.", "SUCCESS" if enable else "WARN")
        return jsonify({"auto_armed": runtime["auto_armed"]})


@app.route("/api/engine/panic-exit", methods=["POST"])
@auth_required
def api_panic_exit():
    with state_lock:
        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        all_closed = close_all_locked(s.get("mode", "PAPER"), brokers, "EMERGENCY EXIT ALL")
        runtime["auto_armed"], runtime["running"], runtime["status_text"] = False, False, "STOPPED"
        persist_engine_state_locked()
        add_log("EMERGENCY EXIT ALL executed!" if all_closed else "EXIT ALL: kuch positions band nahi hui — broker app check karein!", "ERROR")
        return jsonify({"status": "OK" if all_closed else "PARTIAL"})


@app.route("/api/alerts", methods=["GET"])
@auth_required
def api_alerts():
    return jsonify({"ok": True, "items": db_get("alerts", []), "syms": ALERT_SYMS})


@app.route("/api/alerts", methods=["POST"])
@auth_required
def api_alerts_add():
    d = request.json or {}
    sym = str(d.get("sym", "")).upper()
    cond = "above" if d.get("cond") == "above" else "below"
    try:
        price = round(float(d.get("price")), 2)
    except (TypeError, ValueError):
        return jsonify({"error": "Sahi bhav daalein."}), 400
    if sym not in ALERT_SYMS or not (1 <= price <= 10000000):
        return jsonify({"error": "Index ya bhav galat hai."}), 400
    with state_lock:
        alerts = db_get("alerts", [])
        if len([a for a in alerts if a.get("active")]) >= 20:
            return jsonify({"error": "Max 20 chalu alert. Purane hataiye."}), 400
        alerts.insert(0, {"id": f"al{int(time.time() * 1000)}", "sym": sym, "cond": cond, "price": price,
                          "note": str(d.get("note", ""))[:60], "active": True, "made": now_ist().strftime("%d-%b %H:%M")})
        db_set("alerts", alerts[:50])
    return jsonify({"ok": True, "items": alerts[:50]})


@app.route("/api/alerts/delete", methods=["POST"])
@auth_required
def api_alerts_delete():
    aid = str((request.json or {}).get("id", ""))
    with state_lock:
        alerts = [a for a in db_get("alerts", []) if a.get("id") != aid]
        db_set("alerts", alerts)
    return jsonify({"ok": True, "items": alerts})


_WL_RE = re.compile(r"^(NIFTY|BANKNIFTY|FINNIFTY|SENSEX) \d{3,6} (CE|PE)$")


@app.route("/api/watchlist", methods=["GET"])
@auth_required
def api_watchlist():
    items = db_get("watchlist", [])
    idx = {}
    for k in ("NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX"):
        idx[k] = {"ltp": _alert_price(k), "pct": runtime["tick_changes"].get(k)}
    idx["GIFT"] = {"ltp": _alert_price("GIFT"), "pct": GIFT.get("pct")}
    ltps, note = {}, ""
    syms = [w["sym"] for w in items]
    if syms:
        broker = _kotak_broker_for_feed()
        fn = getattr(UniversalBrokerEngine, "get_ltp_many", None)
        if broker and SCRIP_STATUS.get("ok") and callable(fn):
            try:
                if KotakFeed is not None:
                    for sy in syms:
                        info = live_contract(sy)
                        if info:
                            KotakFeed.want(info["seg"], info["token"])
                ltps = fn(broker, syms) or {}
            except Exception:
                ltps = {}
        else:
            note = "Option ka bhav Kotak se aata hai — Demat me Kotak ON + Scrip OK chahiye."
    out, changed = [], False
    for w in items:
        ltp = ltps.get(w["sym"])
        if ltp and not w.get("added_px"):
            w["added_px"], changed = ltp, True  # pehla bhav = jodte waqt ka bhav
        chg = round((ltp - w["added_px"]) / w["added_px"] * 100, 2) if ltp and w.get("added_px") else None
        info = live_contract(w["sym"])
        out.append({**w, "ltp": ltp, "chg_since": chg, "expiry": info["expiry"] if info else None})
    if changed:
        with state_lock:
            db_set("watchlist", items)
    return jsonify({"ok": True, "idx": idx, "items": out, "note": note})


@app.route("/api/watchlist", methods=["POST"])
@auth_required
def api_watchlist_add():
    sym = re.sub(r"\s+", " ", str((request.json or {}).get("sym", "")).upper().strip())
    if not _WL_RE.match(sym):
        return jsonify({"error": "Option sahi likhein, jaise: NIFTY 25900 CE"}), 400
    idx = sym.split()[0]
    if int(sym.split()[1]) % STEP_MAP[idx]:
        return jsonify({"error": f"{idx} ka strike {STEP_MAP[idx]} ke gune me hota hai."}), 400
    with state_lock:
        items = db_get("watchlist", [])
        if any(w["sym"] == sym for w in items):
            return jsonify({"error": "Ye pehle se list me hai."}), 400
        if len(items) >= 20:
            return jsonify({"error": "Max 20 option. Kuch hataiye."}), 400
        items.append({"sym": sym, "added_px": None, "added_at": now_ist().strftime("%d-%b %H:%M")})
        db_set("watchlist", items)
    return jsonify({"ok": True})


@app.route("/api/watchlist/delete", methods=["POST"])
@auth_required
def api_watchlist_delete():
    sym = str((request.json or {}).get("sym", "")).upper().strip()
    with state_lock:
        db_set("watchlist", [w for w in db_get("watchlist", []) if w["sym"] != sym])
    return jsonify({"ok": True})


@app.route("/api/master-review", methods=["GET", "POST"])
@auth_required
def api_master_review():
    if request.method == "GET":
        return jsonify({"ok": True, "report": db_get("master_review", {}) or {}})
    if rate_limited("master", 6, 300):
        return jsonify({"ok": False, "error": "5 minute me max 6 review."}), 429
    try:
        return jsonify({"ok": True, "report": master_review()})
    except Exception as e:
        return jsonify({"ok": False, "error": f"Review error: {type(e).__name__}"}), 500


@app.route("/api/master-review/apply", methods=["POST"])
@auth_required
def api_master_apply():
    """Sirf Master Agent ke sujhaye surakshit settings (LIVE chalu karna kabhi nahi)."""
    d = (request.json or {}).get("apply") or {}
    if not isinstance(d, dict) or not d or any(k not in _MASTER_APPLY_OK for k in d) or d.get("mode", "PAPER") != "PAPER":
        return jsonify({"ok": False, "error": "Ye badlav Master Agent se allowed nahi."}), 400
    for k, v in d.items():
        if k in _NUM_RULES:
            try:
                if not _NUM_RULES[k][0] <= float(v) <= _NUM_RULES[k][1]:
                    raise ValueError
            except (TypeError, ValueError):
                return jsonify({"ok": False, "error": f"Galat value: {k}"}), 400
        if k in ("last_entry", "first_entry", "early_from") and not _HM.match(str(v)):
            return jsonify({"ok": False, "error": f"Galat samay: {k}"}), 400
    with state_lock:
        s = db_get("settings", DEFAULT_SETTINGS)
        if "daily_max_loss" in d and float(d["daily_max_loss"]) > float(s.get("daily_max_loss", 500)):
            return jsonify({"ok": False, "error": "Master Agent Max Loss sirf ghata sakta hai."}), 400
        s.update(d)
        db_set("settings", s)
        add_log("🧠 Master Agent ka sujhav lagu: " + ", ".join(f"{k}={v}" for k, v in d.items()), "SUCCESS")
    return jsonify({"ok": True})


@app.route("/api/bt-study", methods=["GET"])
@auth_required
def api_bt_study():
    tl = TODAY_LIVE if TODAY_LIVE.get("day") == now_ist().strftime("%Y-%m-%d") else {"res": {}, "off": {}}
    return jsonify({"ok": True, "study": bt_study_get(), "on": bool(db_get("settings", DEFAULT_SETTINGS).get("bt_agent_on", True)),
                    "today": {"res": tl.get("res", {}), "off": tl.get("off", {}),
                              "age": int(time.time() - TODAY_LIVE["at"]) if TODAY_LIVE.get("at") else None}})


@app.route("/api/bt-study/run", methods=["POST"])
@auth_required
def api_bt_study_run():
    if rate_limited("btstudy", 3, 600):
        return jsonify({"ok": False, "error": "10 minute me max 3 baar study."}), 429
    if _BT_LOCK.locked():
        return jsonify({"ok": False, "error": "Study pehle se chal rahi hai — 1 min ruken."}), 409
    try:
        st = bt_study_run()
        if is_market_session(db_get("settings", DEFAULT_SETTINGS))[0]:
            today_live_run()
        return jsonify({"ok": True, "study": st})
    except Exception as e:
        return jsonify({"ok": False, "error": f"Study error: {type(e).__name__}"}), 500


@app.route("/api/backtest", methods=["GET"])
@auth_required
def api_backtest():
    if rate_limited("backtest", 10, 300):
        return jsonify({"ok": False, "error": "5 minute me max 10 backtest."}), 429
    sym = str(request.args.get("sym", "NIFTY")).upper()
    strat = str(request.args.get("strategy", "ORB")).upper()
    if sym not in ANALYST_IDX or strat not in ("ORB", "EMA_CROSS", "RSI_REV"):
        return jsonify({"ok": False, "error": "Backtest sirf ORB / EMA_CROSS / RSI_REV aur NIFTY/BANKNIFTY/FINNIFTY par."}), 400
    try:
        days = max(5, min(55, int(request.args.get("days", 30))))
        sl = max(0.05, min(2.0, float(request.args.get("sl", 0.25))))
        tg = max(0.05, min(5.0, float(request.args.get("tgt", 0.5))))
        return jsonify(run_backtest(sym, strat, days, sl, tg))
    except Exception as e:
        return jsonify({"ok": False, "error": f"Backtest error: {type(e).__name__}"}), 500


@app.route("/api/reports/ledger", methods=["GET"])
@auth_required
def api_reports_ledger():
    """Poori pakki trade list (Reports ke liye). Hisaab frontend karta hai."""
    rows = db_get("trade_ledger", None)
    if rows is None:  # pehli baar: aaj ki band trades se shuru karo
        rows = []
        for p in db_get("closed_trades", []):
            rows.append({"d": p.get("exit_date") or runtime.get("trade_date") or now_ist().strftime("%Y-%m-%d"),
                         "t": p.get("exit_time", ""), "sym": p.get("symbol"), "side": p.get("side"),
                         "mode": p.get("mode", "PAPER"), "prod": pos_product(p), "qty": int(p.get("qty", 0)),
                         "en": _entry_px(p), "ex": float(p.get("exit_price", 0) or 0),
                         "g": float(p.get("gross_pnl", p.get("pnl", 0))), "c": float(p.get("charges", 0) or 0),
                         "n": float(p.get("pnl", 0)), "why": str(p.get("exit_reason", ""))[:40],
                         "st": str(p.get("strategy", ""))[:30]})
        db_set("trade_ledger", rows)
    return jsonify({"ok": True, "rows": rows, "max": LEDGER_MAX})


@app.route("/api/feedback", methods=["POST"])
@auth_required
def api_feedback():
    txt = str((request.json or {}).get("text", "")).strip()[:1000]
    if len(txt) < 3:
        return jsonify({"error": "Kuch likhiye (kam se kam 3 akshar)."}), 400
    with state_lock:
        fb = db_get("feedback", [])
        fb.insert(0, {"at": now_ist().strftime("%Y-%m-%d %H:%M"), "text": txt, "ver": APP_VERSION})
        db_set("feedback", fb[:200])
        add_log("📝 Naya feedback save hua (Profile → Feedback me dikhega).", "INFO")
    return jsonify({"ok": True, "items": fb[:20]})


@app.route("/api/feedback", methods=["GET"])
@auth_required
def api_feedback_list():
    return jsonify({"ok": True, "items": db_get("feedback", [])[:20]})


@app.route("/api/engine/exit-pos", methods=["POST"])
@auth_required
def api_exit_pos():
    pid = str((request.json or {}).get("id", ""))
    with state_lock:
        s = db_get("settings", DEFAULT_SETTINGS)
        brokers = db_get("brokers", DEFAULT_BROKERS)
        closed = db_get("closed_trades", [])
        rem, done = [], False
        for p in runtime["open_positions"]:
            if p["id"] == pid and _close_position(p, p.get("mode", s.get("mode", "PAPER")), brokers, "MANUAL EXIT", closed):
                done = True
                add_log(f"MANUAL EXIT {p['symbol']} @ Rs.{p['ltp']} | P&L: Rs.{p['pnl']}", "SUCCESS" if p["pnl"] >= 0 else "WARN")
            else:
                rem.append(p)
        runtime["open_positions"] = rem
        runtime["unrealized_pnl"] = round(sum(float(x.get("pnl", 0.0)) for x in rem), 2)
        db_set("closed_trades", closed[:100])
        persist_engine_state_locked()
        return jsonify({"status": "OK" if done else "FAILED"}), (200 if done else 502)


@app.route("/api/engine/reset", methods=["POST"])
@auth_required
def api_reset():
    with state_lock:
        if is_market_session(db_get("settings", DEFAULT_SETTINGS))[0]:
            return jsonify({"error": "Market khula hai — Reset Day sirf market band hone par (Target / Kill-Switch ki suraksha bachane ke liye). "
                                     "Din ka hisaab raat 12 baje apne aap naya hota hai."}), 400
        if runtime["open_positions"] and db_get("settings", DEFAULT_SETTINGS).get("mode") == "LIVE":
            return jsonify({"error": "LIVE positions khuli hain. Pehle EXIT ALL karein."}), 400
        runtime["realized_pnl"], runtime["unrealized_pnl"] = 0.0, 0.0
        runtime["open_positions"] = []
        if not runtime["auto_armed"]:
            runtime["status_text"] = "STOPPED"
        db_set("closed_trades", [])
        persist_engine_state_locked()
        runtime["profit_lock"], runtime["profit_peak"] = None, 0.0
        runtime["day_lock"], runtime["day_peak"], runtime["guard_stop"] = {}, 0.0, None
        runtime["ml_floor"] = None
        add_log("Day reset: P&L, open & closed trade list cleared.", "INFO")
        return jsonify({"status": "OK"})


_HM = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")
_NUM_RULES = {
    "daily_capital": (1000, 10000000),
    "live_cap_limit": (0, 100000000),
    "daily_profit_target": (1, 10000000),
    "daily_max_loss": (1, 10000000),
    "stop_loss_pct": (0.5, 50),
    "target_pct": (0.5, 300),
    "trailing_sl_pct": (0.5, 50),
    "max_open_positions": (1, 5),
    "max_spread_pct": (0.5, 20),
    "cool_losses": (1, 10),
    "cool_minutes": (5, 240),
    "reentry_gap_min": (0, 60),
    "range_exhaust_pct": (0, 200),
    "max_slip_pct": (0.5, 20),
    "brokerage_mis": (0, 100),
    "brokerage_nrml": (0, 100),
    "vix_spike_pct": (1, 50),
    "straddle_decay_pct": (3, 80),
    "trade_risk_pct": (10, 100),
    "max_trades_day": (1, 30),
    "max_lots_auto": (1, 20),
    "min_conf": (30, 90),
    "recovery_conf": (50, 95),
    "fast_cut_pct": (0.5, 3),
    "fast_cut_sec": (3, 60),
    "day_loss_cap_pct": (1, 25),
    "day_giveback_pct": (10, 80),
}
_BOOL_KEYS = ("news_guard", "ai_dynamic_risk", "breakeven_lock", "ai_auditor_on", "analyst_mode", "bt_agent_on",
              "risk_agent_on", "budget_strike", "master_auto_on", "master_auto_apply", "live_cap_auto",
              "pyramid_on", "smart_exit_on", "profit_guard_on", "data_agent_on", "trend_guard_on", "early_entry_auto", "best_pick_auto", "loss_cut_on", "smart_target_on", "day_loss_cap_on", "tg_alerts_on", "trend_day_on",
              "min_conf_auto", "fast_cut_auto")


@app.route("/api/settings", methods=["POST"])
@auth_required
def api_settings():
    d = request.json or {}
    s = db_get("settings", DEFAULT_SETTINGS)
    errors = []
    if "mode" in d:
        if d["mode"] not in ("PAPER", "LIVE"):
            errors.append("mode")
        elif d["mode"] == "LIVE" and s.get("mode") != "LIVE":
            if not verify_pin(str(d.get("confirm_pin", "")), db_get("auth", {}).get("pinHash", "")):
                return jsonify({"error": "LIVE mode ke liye sahi PIN chahiye."}), 401
            s["mode"] = "LIVE"
            add_log("MODE: LIVE (Real Money) ON kiya gaya.", "WARN")
        else:
            s["mode"] = d["mode"]
    for k, (lo, hi) in _NUM_RULES.items():
        if k in d:
            try:
                v = float(d[k])
                if not (lo <= v <= hi):
                    raise ValueError
                s[k] = int(v) if k == "max_open_positions" else v
            except (TypeError, ValueError):
                errors.append(f"{k} ({lo}-{hi})")
    if "strategy_mode" in d:
        if str(d["strategy_mode"]) in STRATEGIES:
            s["strategy_mode"] = str(d["strategy_mode"])
            if s["strategy_mode"] != "AUTO":
                s["strategy_manual"] = s["strategy_mode"]  # MANUAL par wapas aane ke liye aapki pichhli pasand
        else:
            errors.append("strategy_mode")
    for k in ("market_open", "market_close", "expiry_cutoff", "last_entry", "first_entry", "early_from"):
        if k in d:
            if _HM.match(str(d[k])):
                s[k] = str(d[k])
            else:
                errors.append(f"{k} (HH:MM)")
    for k in _BOOL_KEYS:
        if k in d:
            s[k] = bool(d[k])
    if s.get("market_open", "09:15") >= s.get("market_close", "15:15"):
        errors.append("market_open close se pehle hona chahiye")
    if float(s.get("daily_max_loss", 500)) > float(s.get("daily_capital", 5000)):
        errors.append("max loss capital se zyada nahi ho sakta")
    if errors:
        return jsonify({"error": "Galat value: " + ", ".join(errors)}), 400
    db_set("settings", s)
    return jsonify({"status": "OK"})


@app.route("/api/brokers", methods=["POST", "DELETE"])
@auth_required
def api_brokers():
    brokers = db_get("brokers", DEFAULT_BROKERS)
    if request.method == "POST":
        d = request.json or {}
        if d.get("action") == "TOGGLE":
            for b in brokers:
                if b["id"] == d.get("id"):
                    b["trade_permission"] = not b.get("trade_permission", False)
                    with state_lock:
                        add_log(f"Demat [{b.get('account_label')}] permission {'ON' if b['trade_permission'] else 'OFF'}.", "INFO")
            db_set("brokers", brokers)
            return jsonify({"status": "OK"})
        btype = str(d.get("broker_type", "")).upper()
        if btype not in ("KOTAK_NEO", "ANGEL_ONE", "DHAN"):
            return jsonify({"error": "Broker select karein."}), 400
        if not str(d.get("client_id", "")).strip() or not str(d.get("api_key", "")).strip():
            return jsonify({"error": "Client ID aur API Key zaroori hai."}), 400
        if len(brokers) >= 10:
            return jsonify({"error": "Max 10 demat accounts."}), 400
        new_b = {
            "id": f"BRK{int(time.time() * 1000)}",
            "broker_type": btype,
            "broker_name": str(d.get("broker_name", btype))[:40],
            "account_label": (str(d.get("account_label", "")).strip() or "My Demat")[:40],
            "client_id": str(d.get("client_id", "")).strip()[:60],
            "trade_permission": False,
            "verified": False,
        }
        for f in SECRET_FIELDS:
            if f != "session_token":
                new_b[f] = str(d.get(f, "")).strip()[:500]
        brokers.append(encrypt_broker(new_b))
        db_set("brokers", brokers)
        return jsonify({"status": "ADDED"})
    bid = request.args.get("id")
    brokers = [b for b in brokers if b["id"] != bid]
    db_set("brokers", brokers)
    return jsonify({"status": "DELETED"})


@app.route("/api/auth/change-pin", methods=["POST"])
@auth_required
def api_change_pin():
    if rate_limited("change_pin", 5, 600):
        return jsonify({"error": "Bahut zyada koshish. 10 minute baad try karein."}), 429
    d = request.json or {}
    old_pin, new_pin = str(d.get("old_pin", "")).strip(), str(d.get("new_pin", "")).strip()
    if not re.fullmatch(r"\d{4,8}", new_pin):
        return jsonify({"error": "Naya PIN 4-8 digit (sirf number) ka hona chahiye."}), 400
    auth = db_get("auth", {})
    if not verify_pin(old_pin, auth.get("pinHash", "")):
        return jsonify({"error": "Purana PIN galat hai."}), 401
    auth["pinHash"] = hash_pin(new_pin)
    db_set("auth", auth)
    return jsonify({"status": "OK", "msg": "PIN safaltapoorvak badal gaya!"})


# ---------------------------------------------------------------- AI AGENT: HEALTH CHECKS
# Har check: id, area, status (OK/WARN/FAIL), detail, hint. Koi key, P&L ya client ID isme nahi jata.
def _chk(out, cid, area, status, detail, hint=""):
    out.append({"id": cid, "area": area, "status": status, "detail": str(detail)[:200], "hint": str(hint)[:220]})


def run_health_checks(client=None):
    client = client or {}
    out, now = [], time.time()
    s = db_get("settings", DEFAULT_SETTINGS)
    brokers = db_get("brokers", DEFAULT_BROKERS)
    mode = s.get("mode", "PAPER")

    # 1. Background engine
    alive = {k: t.is_alive() for k, t in _BG.get("threads", {}).items()}
    if not ENGINE_OWNER:
        _chk(out, "engine_owner", "Server", "FAIL", "Is worker ke paas engine lock nahi (multi-worker?)",
             "Render Start Command: gunicorn app:app --workers 1 --threads 8 --timeout 120")
    elif alive and all(alive.values()):
        _chk(out, "bg_threads", "Server", "OK", "Background threads chal rahe: " + ", ".join(alive))
    else:
        dead = [k for k, v in alive.items() if not v] or ["sab"]
        _chk(out, "bg_threads", "Server", "FAIL", "Band threads: " + ", ".join(dead),
             "App restart karein (Render > Manual Deploy). Phir bhi ho to logs bhejein.")

    # 2. Trading loop heartbeat
    eb = runtime.get("engine_beat", 0.0)
    if not eb:
        _chk(out, "engine_loop", "Engine", "WARN", "Auto-engine loop ka abhi tak beat nahi aaya", "1-2 min ruk kar dobara audit karein.")
    elif now - eb > 10:
        _chk(out, "engine_loop", "Engine", "FAIL", f"Auto-engine loop {int(now - eb)}s se ruka hai", "Server restart karein; logs me 'Trading loop error' dekhein.")
    else:
        _chk(out, "engine_loop", "Engine", "OK", "Auto-engine har second chal raha hai")

    # 3. Market feed
    lf = runtime.get("last_market_fetch_ts") or 0.0
    age = int(now - (lf if lf > 0 else APP_START_TS))
    diag = f"Yahoo: {FEED_DIAG.get('yahoo')} | NSE: {FEED_DIAG.get('nse')} | Step: {FEED_DIAG.get('stage')} | Restart: {FEED_DIAG.get('restarts', 0)}"
    if age <= 45:
        _chk(out, "feed_age", "Market Feed", "OK", f"Feed {age}s purana ({runtime.get('market_source')})")
    elif age <= 90:
        _chk(out, "feed_age", "Market Feed", "WARN", f"Feed {age}s purana — {diag}", "Yahoo dheema hai; 🔄 Sync Feed dabayein.")
    else:
        _chk(out, "feed_age", "Market Feed", "FAIL", f"Feed {age}s purana — {diag}",
             "Yahoo HTTP 429 = Render IP block (kuch der baad khulega); TIMEOUT = network; Step atka = thread issue.")
    if FEED_DIAG.get("restarts", 0) >= 3:
        _chk(out, "feed_restarts", "Market Feed", "WARN", f"Watchdog ne feed {FEED_DIAG['restarts']} baar restart kiya", "Yahoo/NSE bar-bar atak raha hai.")
    if lf and not runtime["ticks"].get("SENSEX"):
        _chk(out, "sensex_feed", "Market Feed", "WARN", "SENSEX ka bhav abhi tak nahi aaya", "Yahoo ^BSESN nahi mil raha; SENSEX ka bhav aane tak '--' dikhega.")

    is_open, why = is_market_session(s)
    fz = price_frozen_secs("NIFTY")
    if not is_open:
        _chk(out, "market_session", "Market Feed", "OK",
             f"NSE market band ({why}) — NIFTY {runtime['ticks'].get('NIFTY')} pichla band bhav hai, live nahi. Engine ruke bhav par entry nahi lega.")
    elif "NIFTY" not in PRICE_MOVE and now - APP_START_TS < 300:
        _chk(out, "price_wait", "Market Feed", "WARN", f"Server {int(now - APP_START_TS)}s pehle restart hua — NIFTY bhav hilne ka intezaar",
             "Deploy/restart ke baad 1-3 minute me apne aap ✅ ho jayega. Tab tak engine nayi entry nahi lega.")
    elif fz > 180:
        how = "abhi tak nahi hila" if fz > 86400 else f"{int(fz)}s se nahi hila"
        _chk(out, "price_frozen", "Market Feed", "FAIL", f"Market khula hai par NIFTY ka bhav {how} — {diag}",
             "Yahoo purana data de raha hai. 🔄 Sync Feed dabayein; na sudhre to LIVE band rakhein.")
    else:
        _chk(out, "price_live", "Market Feed", "OK", f"NIFTY bhav live hil raha hai ({int(fz)}s pehle badla)")
    if GIFT["ltp"] and now - GIFT["at"] < 1200:
        _chk(out, "gift_nifty", "Market Feed", "OK", f"GIFT NIFTY {GIFT['ltp']} (NSE IX, {GIFT['ts']})")
    else:
        _chk(out, "gift_nifty", "Market Feed", "WARN", f"GIFT NIFTY live nahi mila ({GIFT['msg']})",
             "NSE site Render IP ko kabhi block karti hai. Ye sirf dikhane ke liye hai — trading par asar nahi.")

    fresh = [k for k, d in ANALYST["idx"].items() if now - d.get("at", 0) < (900 if is_open else 7200)]
    if len(fresh) == len(ANALYST_IDX):
        _chk(out, "analyst", "Super Analyst", "OK", f"Option chain + OI data taza ({', '.join(fresh)})")
    elif now - APP_START_TS < 300:
        _chk(out, "analyst", "Super Analyst", "WARN", "Analyst data load ho raha hai...", "2-3 minute ruken.")
    else:
        _chk(out, "analyst", "Super Analyst", "WARN" if fresh else "FAIL",
             f"Option chain data nahi mila ({len(fresh)}/{len(ANALYST_IDX)}) — {ANALYST.get('msg', '--')}"[:200],
             "NSE kabhi Render IP block karta hai. Tab Auto trade nahi lega (WAIT). Risk tab me Analyst OFF karke purana tareeka chala sakte hain.")

    # 4. Storage & security
    if fs_db:
        _chk(out, "db", "Storage", "OK", "Firebase DB connected")
    else:
        _chk(out, "db", "Storage", "WARN", "SQLite chal raha hai — Render restart par data mit sakta hai", "Render env me FIREBASE_KEY check karein.")
    _chk(out, "encryption", "Security", "OK" if _fernet else "FAIL",
         "Broker key encryption ON" if _fernet else "Encryption OFF", "" if _fernet else "requirements.txt me cryptography daalein.")
    for env, label in (("SECRET_KEY", "Session key"), ("BROKER_ENC_KEY", "Broker encryption key")):
        if os.environ.get(env, "").strip():
            _chk(out, "env_" + env.lower(), "Security", "OK", f"{label} ({env}) set hai")
        else:
            _chk(out, "env_" + env.lower(), "Security", "WARN", f"{env} Render env me set nahi", f"Render > Environment me {env} jodein (40+ akshar).")

    # 5. Kotak / LIVE readiness
    kotak = [b for b in brokers if str(b.get("broker_type", "")).upper() == "KOTAK_NEO"]
    k_on = [b for b in kotak if b.get("trade_permission")]
    if not kotak:
        _chk(out, "kotak", "Kotak LIVE", "WARN", "Kotak demat juda nahi", "Demat tab me Kotak Neo jodein (sirf LIVE ke liye zaroori).")
    elif not k_on:
        _chk(out, "kotak", "Kotak LIVE", "WARN", "Kotak juda hai par OFF hai", "LIVE se pehle Demat tab me ON karein.")
    elif not any(b.get("verified") for b in k_on):
        _chk(out, "kotak", "Kotak LIVE", "FAIL", "Kotak ON hai par login verify nahi hua", "Demat tab me 'Test Login' dabayein; TOTP secret check karein.")
    else:
        _chk(out, "kotak", "Kotak LIVE", "OK", "Kotak ON + VERIFIED")
    if k_on:
        _chk(out, "scrip", "Kotak LIVE", "OK" if SCRIP_STATUS.get("ok") else ("WARN" if SCRIP_STATUS.get("loading") else "FAIL"),
             SCRIP_STATUS.get("msg", "--"),
             "" if SCRIP_STATUS.get("ok") else "Kotak scrip master load nahi hua — Render outbound IP Kotak API dashboard me whitelist hai?")
    if mode == "LIVE":
        ready = bool(k_on) and SCRIP_STATUS.get("ok") and age <= 90
        _chk(out, "live_ready", "Safety", "OK" if ready else "FAIL",
             "LIVE mode: sab taiyar" if ready else "LIVE mode ON hai par Kotak/Scrip/Feed taiyar nahi",
             "" if ready else "Turant PAPER par wapas jayein jab tak sab ✅ na ho.")
        if runtime.get("auto_armed") and not ready:
            _chk(out, "live_auto", "Safety", "FAIL", "LIVE + Auto-Mode ON, par system taiyar nahi", "Auto-Mode STOP karein.")
    if any(p.get("price_src") == "NO_FEED" for p in runtime.get("open_positions", [])):
        _chk(out, "live_nofeed", "Safety", "FAIL", "Kisi LIVE position ka asli LTP nahi aa raha", "Broker app me SL khud lagayein.")

    if mode == "PAPER":
        if not (k_on and SCRIP_STATUS.get("ok")):
            _chk(out, "paper_price", "Engine", "WARN", "PAPER asli bhav ke liye Kotak ON + Scrip chahiye — tab tak nayi entry ruki",
                 "Demat tab me Kotak ON + Test Login karein.")
        else:
            _chk(out, "paper_price", "Engine", "OK", "PAPER trades Kotak ke asli option bhav par (order nahi jata)")

    # 6. Settings sanity
    cap, ml = float(s.get("daily_capital", 0) or 0), float(s.get("daily_max_loss", 0) or 0)
    if cap and ml / cap > 0.2:
        _chk(out, "risk_maxloss", "Risk", "WARN", f"Max loss capital ka {int(ml / cap * 100)}% hai", "Aam taur par 5-10% rakha jata hai.")
    else:
        _chk(out, "risk_maxloss", "Risk", "OK", "Max loss capital ke andar")
    if float(s.get("stop_loss_pct", 6)) > 20:
        _chk(out, "risk_sl", "Risk", "WARN", f"Stop-loss {s.get('stop_loss_pct')}% bahut bada hai", "Options me 5-10% SL aam hai.")

    # 7. Logs
    errs = [l for l in runtime["logs"] if l.get("level") == "ERROR"]
    if errs:
        _chk(out, "log_errors", "Logs", "WARN", f"{len(errs)} ERROR log — aakhri: {errs[0]['msg'][:120]}", "Upar wali error line padhein.")
    else:
        _chk(out, "log_errors", "Logs", "OK", "Logs me koi ERROR nahi")

    # 8. AI / Auto-commit config
    _chk(out, "ai_keys", "AI Agent", "OK" if (os.environ.get("GEMINI_API_KEY") or os.environ.get("CLAUDE_API_KEY")) else "WARN",
         ("AI key: " + ", ".join(k for k, e in (("Gemini", "GEMINI_API_KEY"), ("Claude", "CLAUDE_API_KEY"), ("Vertex", "VERTEX_AI_TOKEN")) if os.environ.get(e)))
         if any(os.environ.get(e) for e in ("GEMINI_API_KEY", "CLAUDE_API_KEY", "VERTEX_AI_TOKEN")) else "Koi AI key set nahi",
         "Render env me GEMINI_API_KEY ya CLAUDE_API_KEY jodein.")
    _chk(out, "autocommit", "AI Agent", "OK" if os.environ.get("GITHUB_TOKEN") else "WARN",
         "GitHub Auto-Commit taiyar" if os.environ.get("GITHUB_TOKEN") else "GITHUB_TOKEN set nahi", "Render env me GITHUB_TOKEN jodein.")

    # 9. Client (APK/WebView) checks
    if client:
        cv = str(client.get("app_version", ""))[:20]
        if cv and cv != APP_VERSION:
            _chk(out, "version_sync", "APK/UI", "WARN", f"UI {cv} hai, server {APP_VERSION}", "templates/index.html purana hai ya cache — app band karke kholein.")
        else:
            _chk(out, "version_sync", "APK/UI", "OK", f"UI aur server dono {APP_VERSION}")
        if client.get("chart_lib") is False:
            _chk(out, "chart_lib", "APK/UI", "FAIL", "Chart library load nahi hui", "Internet/unpkg block — chart nahi dikhega (trading par asar nahi).")
        if client.get("storage_ok") is False:
            _chk(out, "storage", "APK/UI", "WARN", "WebView localStorage band hai", "Settings yaad nahi rahengi; Capacitor me domStorage ON karein.")
        lat = client.get("api_latency_ms")
        if isinstance(lat, (int, float)):
            _chk(out, "latency", "APK/UI", "OK" if lat < 1500 else "WARN", f"Server jawab {int(lat)} ms me",
                 "" if lat < 1500 else "Server dheema (Free plan / door region).")
        if client.get("online") is False:
            _chk(out, "online", "APK/UI", "FAIL", "Phone offline hai", "Internet check karein.")
    return out


def _summary(checks):
    return {k: sum(1 for c in checks if c["status"] == k) for k in ("OK", "WARN", "FAIL")}


# Kami wale area ka asli code AI ko diya jata hai taaki wo fix-code bana sake (koi key/data nahi, sirf code).
_AREA_CODE = {
    "Server": ("ensure_background_threads", "feed_watchdog_loop"),
    "Engine": ("cloud_trading_loop",),
    "Market Feed": ("fetch_yahoo_quote", "sync_market_data_once", "real_market_data_loop"),
    "Super Analyst": ("fetch_option_chain_nse", "_nse_json", "analyst_loop"),
    "Kotak LIVE": ("scrip_master_loop",),
    "Storage": ("db_get", "db_set"),
    "Risk": ("api_settings",),
}


_DEEP_REVIEW = ("step_engine_locked", "is_market_session", "monitor_positions_locked", "sync_market_data_once")


_CODE_CHECK_IDS = {"engine_owner", "bg_threads", "engine_loop", "feed_age", "feed_restarts", "price_frozen",
                   "sensex_feed", "analyst", "db", "encryption"}


def _code_context(checks, limit=7000):
    # Settings wali chetavni (keys, risk...) par code nahi bheja jata — tab gehri code-jaanch hoti hai
    areas = [c["area"] for c in checks if c["status"] != "OK" and c.get("id") in _CODE_CHECK_IDS]
    if not areas:
        # Sab check theek ho tab bhi AI asli engine code padh kar chhupi galtiyan dhoondhe
        areas = ["__deep__"]
    chunks, used, seen = [], 0, set()
    for area in areas:
        for fn_name in (_DEEP_REVIEW if area == "__deep__" else _AREA_CODE.get(area, ())):
            if fn_name in seen:
                continue
            seen.add(fn_name)
            fn = globals().get(fn_name)
            if not fn:
                continue
            try:
                src = inspect.getsource(fn)
            except (OSError, TypeError):
                continue
            src = src[:2500]
            if used + len(src) > limit:
                return "\n\n".join(chunks)
            chunks.append(f"# --- app.py: {fn_name} ---\n{src}")
            used += len(src)
    return "\n\n".join(chunks)


@app.route("/api/agent/health", methods=["GET", "POST"])
@auth_required
def api_agent_health():
    client = (request.json or {}).get("client") if request.method == "POST" else None
    checks = run_health_checks(client)
    return jsonify({"ok": True, "version": APP_VERSION, "checks": checks, "summary": _summary(checks),
                    "ai_keys": {"gemini": bool(os.environ.get("GEMINI_API_KEY")), "claude": bool(os.environ.get("CLAUDE_API_KEY")),
                                "vertex": bool(os.environ.get("VERTEX_AI_TOKEN"))}})


@app.route("/api/agent/audit", methods=["POST"])
@auth_required
def api_agent_audit():
    if rate_limited("ai_audit", 6, 300):
        return jsonify({"ok": False, "error": "5 minute me max 6 AI audit (free quota bachane ke liye)."}), 429
    data = request.json or {}
    enabled = bool(data.get("gemini_connected", False))
    provider = str(data.get("provider", "gemini_ai")).strip()
    if provider not in ("gemini_ai", "gemini_cloud", "claude_ai"):
        provider = "gemini_ai"
    checks = run_health_checks(data.get("client") if isinstance(data.get("client"), dict) else None)
    with state_lock:
        vix = runtime["market_intel"].get("india_vix") or 14.0
        meta = {
            "app_version": APP_VERSION,
            "error_count": sum(1 for l in runtime["logs"] if l.get("level") == "ERROR"),
            "warn_count": sum(1 for l in runtime["logs"] if l.get("level") == "WARN"),
            "db_backend": "Firebase" if fs_db else "SQLite",
            "keep_alive_active": True,
            "auto_armed": runtime["auto_armed"],
            "vix_level": "HIGH" if vix >= 18 else "NORMAL",
            "checks": checks,
            "code_context": _code_context(checks),
        }
    res = VajraMultiRoleAgent.run_cloud_audit(enabled, provider, meta)
    res["checks"] = checks
    res["summary"] = _summary(checks)
    return jsonify(res)


COMMIT_ALLOWED = ("ai_agent.py", "app.py", "templates/index.html", "broker_engine.py")


def _precheck_code(file_path, code):
    if len(code) < 200:
        return "Code bahut chhota hai — poori file paste karein."
    if len(code) > 500 * 1024:
        return "File 500KB se badi hai."
    head = code.lstrip("\ufeff \t\r\n")[:200].lower()
    if file_path.endswith(".html") and not head.startswith(("<!doctype html", "<html")):
        return "Ye HTML file nahi hai (shuruaat <!DOCTYPE html> se honi chahiye). Galat file chuni hai."
    if file_path.endswith(".py") and head.startswith("<"):
        return "Ye Python file nahi, HTML hai. Galat file chuni hai."
    if file_path.endswith(".py"):
        try:
            compile(code, file_path, "exec")
        except SyntaxError as e:
            return f"Python syntax error line {e.lineno}: {e.msg}"
        must = {
            "app.py": ("app = Flask(", "@app.route"),
            "broker_engine.py": ("class UniversalBrokerEngine",),
            "ai_agent.py": ("class VajraMultiRoleAgent",),
        }.get(file_path, ())
        for m in must:
            if m not in code:
                return f"Galat file lagti hai: '{m}' nahi mila. Sahi file chunein."
    if file_path.endswith(".html"):
        low = code.lower()
        if "</html>" not in low[-300:] or "/api/status" not in code:
            return "Ye poori index.html nahi lagti (<html>...</html> aur /api/status zaroori)."
    return None


def _commit_block_reason():
    """Commit = Render restart (Free plan par 5-7 min). LIVE trade khuli ho to us dauraan SL nigrani ruk jayegi — rok do."""
    with state_lock:
        live_open = [p["symbol"] for p in runtime["open_positions"] if p.get("mode") == "LIVE"]
        s = db_get("settings", DEFAULT_SETTINGS)
        armed_live = runtime.get("auto_armed") and s.get("mode") == "LIVE" and is_market_session(s)[0]
    if live_open:
        return f"LIVE trade khuli hai ({', '.join(live_open[:3])}). Commit se server 2-3 min restart hoga aur SL nigrani ruk jayegi — pehle trade band karein."
    if armed_live:
        return "LIVE Auto market ke samay chalu hai. Restart ke beech entry adhoori reh sakti hai — pehle Auto STOP karein, phir commit."
    return None


@app.route("/api/agent/autocommit", methods=["POST"])
@auth_required
def api_agent_autocommit():
    if rate_limited("autocommit", 5, 600):
        return jsonify({"ok": False, "msg": "10 minute me max 5 commit."}), 429
    data = request.json or {}
    file_path = str(data.get("file_path", "")).strip()
    new_code = str(data.get("new_code", ""))
    for _ch in ("\u200b", "\u200c", "\u200d", "\ufeff", "\u2060"):
        new_code = new_code.replace(_ch, "")  # mobile copy-paste ke chhupe characters hatao
    commit_msg = (str(data.get("commit_msg", "AI Agent Auto-Fix")).strip() or "AI Agent Auto-Fix")[:120]
    if file_path not in COMMIT_ALLOWED:
        return jsonify({"ok": False, "msg": "Sirf app ki 4 files me commit ho sakta hai."}), 400
    if not verify_pin(str(data.get("pin", "")), db_get("auth", {}).get("pinHash", "")):
        return jsonify({"ok": False, "msg": "Commit ke liye sahi App PIN daalein."}), 401
    blk = _commit_block_reason()
    if blk:
        return jsonify({"ok": False, "msg": "Commit roka: " + blk}), 409
    err = _precheck_code(file_path, new_code)
    if err:
        return jsonify({"ok": False, "msg": "Commit roka: " + err}), 400
    res = VajraMultiRoleAgent.auto_commit_to_github(file_path, new_code, commit_msg)
    with state_lock:
        add_log(f"AUTO-COMMIT {file_path}: {'OK' if res.get('ok') else 'FAIL'}", "SUCCESS" if res.get("ok") else "ERROR")
    return jsonify(res)


# ================================================================ CODE BUILDER (sujhav -> poori file -> PIN se commit)
_CODE_DRAFTS = {}   # id -> {file, code, at, summary}
_BUILD_FILES = {"app.py": "app.py", "templates/index.html": os.path.join("templates", "index.html"),
                "broker_engine.py": "broker_engine.py", "ai_agent.py": "ai_agent.py"}
_BUILD_DESC = {"app.py": "server, trading engine, niyam (SL/target/entry/exit), agents, settings, API routes",
               "templates/index.html": "poori screen (UI): buttons, tabs, cards, switches, settings form, JS",
               "broker_engine.py": "Kotak Neo se order, bhav, fund, login",
               "ai_agent.py": "Gemini AI: audit, sujhav, Code Builder, GitHub commit"}


def _read_live_file(fp):
    base = os.path.dirname(os.path.abspath(__file__))
    with open(os.path.join(base, _BUILD_FILES[fp]), "r", encoding="utf-8") as f:
        return f.read()


@app.route("/api/agent/build", methods=["POST"])
@auth_required
def api_agent_build():
    if rate_limited("ai_build", 5, 900):
        return jsonify({"ok": False, "msg": "15 minute me max 5 baar code banwa sakte hain."}), 429
    d = request.json or {}
    task = str(d.get("task", "")).strip()[:1500]
    fp = str(d.get("file", "auto")).strip()
    if len(task) < 8:
        return jsonify({"ok": False, "msg": "Sujhav/kaam thoda saaf likhein."}), 400
    pick = None
    if fp == "auto":
        pick = VajraMultiRoleAgent.pick_files(task, _BUILD_DESC) if hasattr(VajraMultiRoleAgent, "pick_files") else {"files": ["app.py"], "why": "", "by": "-"}
        fps = [f for f in pick["files"] if f in _BUILD_FILES] or ["app.py"]
    elif fp in _BUILD_FILES:
        fps = [fp]
    else:
        return jsonify({"ok": False, "msg": "File galat."}), 400
    if not hasattr(VajraMultiRoleAgent, "build_patch"):
        return jsonify({"ok": False, "msg": "ai_agent.py purana hai — naya ai_agent.py lagayein."})
    import difflib
    results, gid = [], secrets.token_hex(6)
    for f in fps:
        out = {"ok": False, "file": f}
        try:
            old = _read_live_file(f)
        except Exception:
            out["msg"] = "Server par file nahi padh paya."
            results.append(out)
            continue
        res = VajraMultiRoleAgent.build_patch(task, f, old, others=fps if len(fps) > 1 else None)
        if not res.get("ok"):
            out["msg"] = res.get("msg") or "AI se jawab nahi mila"
            results.append(out)
            continue
        new, applied, problems = old, 0, []
        for i, e in enumerate((res.get("edits") or [])[:25], 1):
            fd, rp = str(e.get("find", "")), str(e.get("replace", ""))
            c = new.count(fd) if fd else 0
            if c != 1:
                problems.append(f"Badlav {i}: purana hissa {'nahi mila' if c == 0 else f'{c} jagah mila'}")
                continue
            new = new.replace(fd, rp, 1)
            applied += 1
        out.update(label=res.get("label"), summary=res.get("summary", ""), benefits=res.get("benefits") or [], risks=res.get("risks") or [],
                   test_steps=res.get("test_steps") or [], applied=applied, problems=problems)
        if not applied:
            out["msg"] = "AI ka koi badlav file par lag nahi saka. " + "; ".join(problems[:3])
            results.append(out)
            continue
        err = _precheck_code(f, new)
        if err:
            out["msg"] = "Bana code jaanch me fail: " + err + " — commit nahi hoga."
            results.append(out)
            continue
        diff = list(difflib.unified_diff(old.splitlines(), new.splitlines(), "purana", "naya", n=1, lineterm=""))
        did = secrets.token_hex(6)
        _CODE_DRAFTS[did] = {"file": f, "code": new, "at": time.time(), "summary": out["summary"][:90], "gid": gid}
        out.update(ok=True, draft_id=did, size=len(new), diff="\n".join(diff[:160]), diff_lines=len(diff))
        results.append(out)
    for k in sorted(_CODE_DRAFTS, key=lambda k: _CODE_DRAFTS[k]["at"])[:-8]:
        _CODE_DRAFTS.pop(k, None)
    good = [r for r in results if r.get("ok")]
    top = dict(results[0]) if results else {}
    top.update(ok=bool(good) and len(good) == len(results), files=results, group_id=gid if good else None,
               picked=(pick or {}).get("why", ""), picked_by=(pick or {}).get("by", "aap"),
               note="Har file poori bani aur syntax jaanch pass. Download karke dekhein / PIN se Commit karein; pehle PAPER me test.")
    if good and len(good) < len(results):
        top["msg"] = "Kuch file ka badlav nahi bana (neeche wajah) — adhoora badlav commit na karein, dobara try karein."
    elif not good:
        top["msg"] = top.get("msg") or "Code nahi bana."
    with state_lock:
        add_log(f"🛠️ Code Builder: {', '.join(r['file'] for r in good) or '-'} ka draft bana ({len(good)}/{len(results)} file) — commit ka intezaar.", "INFO")
    return jsonify(top)


@app.route("/api/agent/build-file/<did>", methods=["GET"])
@auth_required
def api_agent_build_file(did):
    dr = _CODE_DRAFTS.get(did)
    if not dr:
        return jsonify({"ok": False, "msg": "Draft purana ho gaya — dobara banayein."}), 404
    return jsonify({"ok": True, "file": dr["file"], "code": dr["code"]})


_DL_TOKENS = {}  # token -> (draft_id, kab tak)


@app.route("/api/agent/build-link/<did>", methods=["POST"])
@auth_required
def api_agent_build_link(did):
    """Draft file ka 30 min wala download link — Chrome me khol kar .txt file save ho jati hai (copy-paste me katti nahi)."""
    if did not in _CODE_DRAFTS:
        return jsonify({"ok": False, "msg": "Draft purana ho gaya — dobara banayein."}), 404
    now = time.time()
    for k in [k for k, v in _DL_TOKENS.items() if v[1] < now]:
        _DL_TOKENS.pop(k, None)
    tok = secrets.token_urlsafe(24)
    _DL_TOKENS[tok] = (did, now + 1800)
    return jsonify({"ok": True, "url": request.host_url.rstrip("/") + "/dl/" + tok})


@app.route("/dl/<tok>", methods=["GET"])
def dl_draft(tok):
    if rate_limited("dl", 20, 300):
        return "Bahut zyada download. 5 min baad.", 429
    hit = _DL_TOKENS.get(tok)
    if not hit or hit[1] < time.time() or hit[0] not in _CODE_DRAFTS:
        return "Link purana/galat hai — app me dobara banayein.", 404
    dr = _CODE_DRAFTS[hit[0]]
    order = list(_BUILD_FILES)
    num = (order.index(dr["file"]) + 1) if dr["file"] in order else 9
    name = f"{num}_" + dr["file"].replace("templates/", "").replace(".", "_") + "_naya.txt"   # 1_app_py pehle commit, phir 2_index_html
    resp = make_response(dr["code"])
    resp.headers["Content-Type"] = "text/plain; charset=utf-8"
    resp.headers["Content-Disposition"] = f'attachment; filename="{name}"'
    resp.headers["Cache-Control"] = "no-store"
    return resp


@app.route("/api/agent/build-commit", methods=["POST"])
@auth_required
def api_agent_build_commit():
    if rate_limited("autocommit", 5, 600):
        return jsonify({"ok": False, "msg": "10 minute me max 5 commit."}), 429
    d = request.json or {}
    dr = _CODE_DRAFTS.get(str(d.get("draft_id", "")))
    if not dr or time.time() - dr["at"] > 3600:
        return jsonify({"ok": False, "msg": "Draft nahi mila/1 ghante se purana — dobara banayein."}), 404
    if not verify_pin(str(d.get("pin", "")), db_get("auth", {}).get("pinHash", "")):
        return jsonify({"ok": False, "msg": "Commit ke liye sahi App PIN daalein."}), 401
    blk = _commit_block_reason()
    if blk:
        return jsonify({"ok": False, "msg": "Commit roka: " + blk}), 409
    err = _precheck_code(dr["file"], dr["code"])
    if err:
        return jsonify({"ok": False, "msg": "Commit roka: " + err}), 400
    res = VajraMultiRoleAgent.auto_commit_to_github(dr["file"], dr["code"], "AI Code Builder: " + dr["summary"])
    with state_lock:
        add_log(f"🛠️ Code Builder COMMIT {dr['file']}: {'OK' if res.get('ok') else 'FAIL'}", "SUCCESS" if res.get("ok") else "ERROR")
    return jsonify(res)


@app.route("/api/tg/check", methods=["POST"])
@auth_required
def api_tg_check():
    """📨 Telegram Guard abhi jaancho + theek ho to ek 'jud gaya' sandesh."""
    if rate_limited("tg_check", 5, 300):
        return jsonify({"ok": False, "msg": "5 min me max 5 baar."}), 429
    g = dict(tg_guard_check())
    if g.get("ok"):
        tok, chat = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip(), os.environ.get("TELEGRAM_CHAT_ID", "").strip()
        try:
            requests.post(f"https://api.telegram.org/bot{tok}/sendMessage",
                          json={"chat_id": chat, "text": f"✅ VajraTrade {APP_VERSION} jud gaya — trade alert yahin aayenge."}, timeout=8)
        except Exception:
            pass
    return jsonify({"ok": bool(g.get("ok")), "msg": g.get("why", "")})


@app.route("/api/agent/build-commit-all", methods=["POST"])
@auth_required
def api_agent_build_commit_all():
    """🛠️ Ek kaam ki saari file ek saath commit (pehle sab jaanch; ek bhi fail to koi nahi). app.py pehle, phir baaki."""
    if rate_limited("autocommit", 5, 600):
        return jsonify({"ok": False, "msg": "10 minute me max 5 commit."}), 429
    d = request.json or {}
    gid = str(d.get("group_id", ""))
    drs = [v for v in _CODE_DRAFTS.values() if v.get("gid") == gid and time.time() - v["at"] <= 3600]
    if not gid or not drs:
        return jsonify({"ok": False, "msg": "Draft nahi mila/1 ghante se purana — dobara banayein."}), 404
    if not verify_pin(str(d.get("pin", "")), db_get("auth", {}).get("pinHash", "")):
        return jsonify({"ok": False, "msg": "Commit ke liye sahi App PIN daalein."}), 401
    blk = _commit_block_reason()
    if blk:
        return jsonify({"ok": False, "msg": "Commit roka: " + blk}), 409
    for dr in drs:
        err = _precheck_code(dr["file"], dr["code"])
        if err:
            return jsonify({"ok": False, "msg": f"Commit roka ({dr['file']}): {err} — koi file commit nahi hui."}), 400
    order = list(_BUILD_FILES)
    done = []
    for dr in sorted(drs, key=lambda v: order.index(v["file"]) if v["file"] in order else 9):
        res = VajraMultiRoleAgent.auto_commit_to_github(dr["file"], dr["code"], "AI Code Builder: " + dr["summary"])
        with state_lock:
            add_log(f"🛠️ Code Builder COMMIT {dr['file']}: {'OK' if res.get('ok') else 'FAIL'}", "SUCCESS" if res.get("ok") else "ERROR")
        if not res.get("ok"):
            return jsonify({"ok": False, "msg": f"{', '.join(done) + ' commit ho gayi; ' if done else ''}{dr['file']} commit fail: {res.get('msg', '')}"})
        done.append(dr["file"])
    return jsonify({"ok": True, "msg": f"✅ {len(done)} file commit: {', '.join(done)}. ~3 min me naya version chalu — app band karke kholiye."})


@app.route("/api/brokers/test", methods=["POST"])
@auth_required
def api_test_broker():
    bid = (request.json or {}).get("id")
    brokers = db_get("brokers", DEFAULT_BROKERS)
    for i, b in enumerate(brokers):
        if b["id"] == bid:
            try:
                res = UniversalBrokerEngine.test_connection(decrypt_broker(b))
            except Exception as e:
                res = {"ok": False, "msg": f"Test error: {str(e)[:80]}"}
            b["verified"] = bool(res.get("ok"))
            if res.get("session_token"):
                b["session_token"] = res["session_token"]
            brokers[i] = encrypt_broker(b)
            db_set("brokers", brokers)
            with state_lock:
                add_log(f"Demat Login Test [{b['broker_name']}]: {res.get('msg')}", "SUCCESS" if res.get("ok") else "ERROR")
            return jsonify({"ok": bool(res.get("ok")), "msg": res.get("msg", "Done")})
    return jsonify({"ok": False, "msg": "Broker not found."}), 404


# ================================================================ 🌙 GIFT NIFTY 24x7 PAPER LAB — ASLI SYSTEM KI NAKAL
# Lab APNA koi niyam nahi chalata: asli app ke wahi functions — Super Analyst (_votes + _analyst_combine), Smart AUTO
# (_smart_regime), strategy (_strategy_dir_from), EMA/RSI/ORB (_tech_calc), Risk Agent (_risk_agent_calc + _eff_merge),
# trade ke niyam (_exit_rules: No-Loss, Profit Lock, Trail, Smart exit, Target, Profit Run), kharcha (_apply_charges).
# Setting Lab ki APNI (LAB["cfg"], shuru me asli ki copy) — dono ki setting alag, taaki Lab aur asli me uljhan na ho.
# Sirf NIFTY ki jagah GIFT NIFTY ka asli bhav. Asli NIYAM (code) badle to Lab bhi apne aap badle.
# ALAG: apna bhav (apna NSE session), apne trade/P&L (DB "gift_lab"), apna lock. runtime, SMART, RISK_AGENT, ANALYST,
# GIFT/GIFT_HIST chart, Reports, Ledger, Kotak — kuch nahi badalta. Koi order nahi jata. Option bhav nakli (GIFT chaal se).
LAB_LOCK = threading.Lock()
LAB_SET_DEF = {"on": False, "auto_entry": True}
# Lab ki APNI setting (shuru me asli ki copy, phir alag). Lab me badlo — asli par asar nahi; asli badlo — Lab nahi badlega.
LAB_CFG_NUM = ("daily_capital", "daily_profit_target", "daily_max_loss", "stop_loss_pct", "target_pct", "trailing_sl_pct",
               "max_open_positions", "cool_losses", "cool_minutes", "reentry_gap_min", "range_exhaust_pct", "vix_spike_pct",
               "trade_risk_pct", "day_giveback_pct", "max_trades_day", "max_lots_auto", "day_loss_cap_pct", "min_conf", "recovery_conf", "fast_cut_pct", "fast_cut_sec")
LAB_CFG_BOOL = ("risk_agent_on", "analyst_mode", "pyramid_on", "smart_exit_on", "breakeven_lock", "bt_agent_on", "budget_strike", "news_guard",
                "profit_guard_on", "static_guard", "trend_guard_on", "early_entry_auto", "best_pick_auto", "loss_cut_on", "smart_target_on", "day_loss_cap_on", "trend_day_on", "min_conf_auto", "fast_cut_auto")
LAB_CFG_HM = ("last_entry", "expiry_cutoff", "market_close", "first_entry", "early_from")
LAB_ONLY_DEF = {"static_guard": True}   # 🧪 sirf Lab ka prayog: 10:30 ke baad Asia/FII/Max Pain tabhi gine jab bhav (EMA/Momentum) bhi saath ho
LAB_CFG_KEYS = LAB_CFG_NUM + LAB_CFG_BOOL + LAB_CFG_HM + ("strategy_mode",)


def _lab_cfg_from_real():
    real = {**DEFAULT_SETTINGS, **LAB_ONLY_DEF, **(db_get("settings", DEFAULT_SETTINGS) or {})}
    return {k: real.get(k) for k in LAB_CFG_KEYS if real.get(k) is not None}


LAB_DELTA = 0.5          # ATM option bhav = GIFT badlav × 0.5
LAB_OTM = ((1.0, 0.5), (0.75, 0.4), (0.55, 0.3), (0.4, 0.22), (0.28, 0.15))   # 0-4 strike OTM: (ATM bhav ka hissa, delta)
LAB_THETA_HR = 1.0       # GIFT chalu ho tab premium har ghante ~1% ghise
LAB_TICK = 15                # Lab ka niyam-chakra har 15 sec (NSE call sirf raat me, har 30 sec ya usse kam)
LAB_VDAY_MIN = 375       # Lab ka "din" = 9:15 se 15:30 (375 min) — GIFT session lamba ho to agla Lab din shuru
LAB_STILL_SEC = 600      # 10 min GIFT na hile = GIFT session band (session ke ghante ke bahar)
LAB_STILL_IN_SESS = 1800 # GIFT ke chalu ghante (06:30-15:40, 16:35-02:45 IST) me 30 min — itna kam ruka = feed der, session band nahi (23 Dec 18:28)


def _gift_hours(t=None):
    hm = (t or now_ist()).strftime("%H:%M")
    return "06:30" <= hm <= "15:40" or hm >= "16:35" or hm <= "02:45"


def _lab_load():
    d = db_get("gift_lab", {}) or {}
    st = dict(LAB_SET_DEF)
    st.update({k: v for k, v in (d.get("set") or {}).items() if k in LAB_SET_DEF})
    m1 = [list(x) for x in (db_get("gift_lab_m1", []) or []) if isinstance(x, (list, tuple)) and len(x) == 5]
    pos = [p for p in (d.get("pos") or []) if isinstance(p, dict) and "entry_price" in p]   # purane (v3.9.8) format wale chhode
    cfg = d.get("cfg") if isinstance(d.get("cfg"), dict) else None
    if not cfg:
        cfg = _lab_cfg_from_real()
    cfg = {**{k: v for k, v in {**DEFAULT_SETTINGS, **LAB_ONLY_DEF}.items() if k in LAB_CFG_KEYS}, **cfg}   # naye niyam ki default
    return {"set": st, "cfg": {k: v for k, v in cfg.items() if k in LAB_CFG_KEYS}, "cfg_copied": d.get("cfg_copied") or now_ist().strftime("%d %b %H:%M"), "pos": pos, "closed": list(d.get("closed") or [])[:60], "day": d.get("day") or "",
            "pnl_day": float(d.get("pnl_day") or 0), "pnl_total": float(d.get("pnl_total") or 0),
            "wins": int(d.get("wins") or 0), "losses": int(d.get("losses") or 0), "last_exit_ts": float(d.get("last_exit_ts") or 0),
            "last_entry_ts": 0.0, "sl_streak": int(d.get("sl_streak") or 0), "cool_until": float(d.get("cool_until") or 0),
            "profit_lock": d.get("profit_lock"), "profit_peak": float(d.get("profit_peak") or 0), "halt": d.get("halt") or "",
            "halt_why": d.get("halt_why") or "", "guard": d.get("guard") or "", "guard_why": d.get("guard_why") or "",
            "logs": list(d.get("logs") or [])[:40], "basis": d.get("basis"), "sessions": [float(x) for x in (d.get("sessions") or [])][-12:],
            "sess_live": bool(d.get("sess_live")), "saved_at": float(d.get("saved_at") or 0), "m1": m1[-4320:],
            "g": {"ltp": None, "at": 0.0, "move_at": time.time(), "msg": "abhi tak nahi aaya"}, "saved": 0.0, "m1_saved": time.time(),
            "view": 0.0, "dirty": False, "brain": {}, "logt": {}}


LAB = _lab_load()
_LAB_HTTP = {"s": None, "at": 0.0}


def _lab_log(msg, lvl="INFO"):
    LAB["logs"].insert(0, {"t": now_ist().strftime("%H:%M:%S"), "l": lvl, "m": str(msg)[:240]})
    del LAB["logs"][40:]
    LAB["dirty"] = True


def _lab_log_every(key, sec, msg, lvl="INFO"):
    if time.time() - LAB["logt"].get(key, 0) > sec:
        LAB["logt"][key] = time.time()
        _lab_log(msg, lvl)


def _lab_fetch_gift():
    """Lab ka APNA GIFT bhav — app ke GIFT/GIFT_HIST (Market chart, candle) ko bilkul nahi chhuta."""
    try:
        if _LAB_HTTP["s"] is None or time.time() - _LAB_HTTP["at"] > 300:
            sess = requests.Session()
            sess.get("https://www.nseindia.com", headers=HTTP_HEADERS, timeout=4)
            _LAB_HTTP.update(s=sess, at=time.time())
        r = _LAB_HTTP["s"].get(GIFT_URL, headers=HTTP_HEADERS, timeout=5)
        if r.status_code != 200:
            _LAB_HTTP["s"] = None
            return None, f"NSE HTTP {r.status_code}"
        g = _find_key(r.json(), "giftNifty")
        if isinstance(g, list):
            g = g[0] if g else None
        ltp = _num(g.get("lastprice")) if isinstance(g, dict) else None
        if not ltp or ltp <= 0:
            return None, "GIFT bhav khali"
        return round(ltp, 2), "OK"
    except Exception as e:
        _LAB_HTTP["s"] = None
        return None, type(e).__name__


# ---------------- Lab ki ghadi: GIFT session shuru = 9:15. Har 375 min par naya Lab din (asli din jaisa 9:15-15:30).
def _lab_vday(t):
    """(din-id, Lab ka samay HH:MM) — t kis GIFT session ke kis Lab din me hai."""
    ss = [x for x in LAB["sessions"] if x <= t]
    if not ss:
        return "000000000000", "00:00"
    st = ss[-1]
    el = (t - st) / 60.0
    k = int(el // LAB_VDAY_MIN)
    vstart = st + k * LAB_VDAY_MIN * 60
    m = int((t - vstart) // 60) + 555
    return f"{int(vstart):012d}", f"{m // 60:02d}:{m % 60:02d}"


def _lab_candles5():
    """GIFT ke 1-min bhav se 5-min candle — asli app ke Yahoo NIFTY candle jaisa format (d, hm, o, h, l, c)."""
    out, cur = [], None
    for t, o, h, l, c in LAB["m1"]:
        d, hm = _lab_vday(t)
        mm = int(hm[:2]) * 60 + int(hm[3:])
        b = f"{(mm - mm % 5) // 60:02d}:{(mm - mm % 5) % 60:02d}"
        if cur and cur["d"] == d and cur["hm"] == b:
            cur["h"], cur["l"], cur["c"] = max(cur["h"], h), min(cur["l"], l), c
        else:
            cur = {"t": t, "d": d, "hm": b, "o": o, "h": h, "l": l, "c": c}
            out.append(cur)
    return out


def _lab_mtf():
    out = {}
    for iv, sec in (("15m", 900), ("60m", 3600)):
        closes, last_b = [], None
        for t, _o, _h, _l, c in LAB["m1"]:
            b = int(t // sec)
            if b == last_b:
                closes[-1] = c
            else:
                closes.append(c)
                last_b = b
        if len(closes) >= 25:
            out[iv] = 1 if _ema(closes[-60:], 9) > _ema(closes[-60:], 21) else -1
    return out


def _lab_brain(now, g):
    """Asli app ke functions GIFT data par: Super Analyst, Smart AUTO, strategy signal, Risk Agent."""
    s = {**DEFAULT_SETTINGS, **LAB_ONLY_DEF, **LAB["cfg"], "mode": "PAPER"}   # Lab ki APNI setting — asli setting se alag
    today, vhm = _lab_vday(now)
    c5 = _lab_candles5()
    dc = [x for x in c5 if x["d"] == today and "09:15" <= x["hm"] < "15:30"]
    closes = [x["c"] for x in c5][-120:]
    orb = [(x["h"], x["l"]) for x in dc if x["hm"] < "09:30"]
    tech = _tech_calc(closes, orb, vhm)
    basis = float(LAB["basis"] or 0.0)
    spot = g - basis                                             # GIFT ko NIFTY ke barabar (basis ghata kar)
    prev = [x["c"] for x in c5 if x["d"] < today]
    chg = (g - prev[-1]) / prev[-1] * 100 if prev else ((g - dc[0]["o"]) / dc[0]["o"] * 100 if dc else 0.0)
    d = {k: v for k, v in (ANALYST["idx"].get("NIFTY") or {}).items() if k not in ("chain", "tech")}
    d["tech"] = tech or {}
    intel = runtime["market_intel"]
    ctx = {"spot": spot, "chg": chg, "n_chg": 0.0, "b_chg": 0.0, "heavy": None, "breadth": None, "mtf": _lab_mtf(),
           "sent": intel.get("sentiment"), "asia": intel.get("asia_chg")}
    v, vwhy = _votes("NIFTY", d, ANALYST.get("fii") or {}, ctx)
    s_cfg = {**DEFAULT_SETTINGS, **LAB_ONLY_DEF, **LAB["cfg"]}
    if s_cfg.get("static_guard") and vhm >= "10:30":
        pd = (v.get("ema") or 0) + (v.get("momentum") or 0)
        pd = 1 if pd > 0 else (-1 if pd < 0 else 0)
        for k in ("asia", "fii", "max_pain"):
            if v.get(k) and (pd == 0 or (v[k] > 0) != (pd > 0)):
                v[k] = 0
                vwhy[k] = str(vwhy.get(k, "")) + " (Lab: bhav saath nahi, gina nahi)"
    dec = _analyst_combine(v, vwhy)
    # Smart AUTO (asli niyam) — Backtest Agent ka asli nateeja padh kar
    study = bt_study_get()
    bt = {st: {"pts": 0, "win": 0, **((study.get("res", {}).get("NIFTY", {}).get(st) or {}).get("long") or {})} for st in BT_STRATS}
    agent_on = bool(s.get("bt_agent_on", True))
    good = lambda st: (not agent_on) or (bt_ok("NIFTY", st) and float((bt.get(st) or {}).get("win", 0) or 0) >= 50)
    try:
        strat, regime, swhy = _smart_regime(c5, today, vhm, good, bt, False)
    except Exception as e:
        strat, regime, swhy = "ANALYST", "MIXED", f"Smart: {type(e).__name__}"
    # Risk Agent (asli) — Lab ke apne aaj ke nuksaan / trade par
    if s.get("risk_agent_on", True):
        led = [{"d": x.get("vday"), "why": x.get("reason", "")} for x in LAB["closed"]]
        vals, rwhy = _risk_agent_calc(s, regime, hm=vhm, realized=LAB["pnl_day"], ledger=led)
        eff = _ml_floor(_eff_merge(s, vals), float(LAB.get("pnl_day") or 0) + sum(float(p.get("pnl") or 0) for p in LAB.get("pos") or []), LAB)
        if eff.get("_ml_floor"):
            rwhy = list(rwhy) + [f"🔒 aaj nuksaan ho chuka — Max Loss ₹{int(eff['daily_max_loss'])} se upar nahi"]
    else:
        eff, rwhy = dict(s), ["Risk Agent MANUAL — aapki likhi value"]
    b = {"today": today, "hm": vhm, "dec": dec, "strategy": strat, "regime": regime, "swhy": swhy, "eff": eff, "rwhy": rwhy,
         "tech": tech, "spot": round(spot, 2), "chg": round(chg, 3), "s": s, "c5": c5, "dc": dc}
    LAB["brain"] = b
    return b


def _lab_pick(b):
    """pick_analyst_trades ka NIFTY wala hissa (wahi kram, wahi rok)."""
    eff, vhm, dc = b["eff"], b["hm"], b["dc"]
    if not eff.get("analyst_mode", True):
        if abs(b["chg"]) < 0.05:
            return None, f"Market Study: GIFT din me {b['chg']:+.2f}% — chaal kam"
        return ("CE" if b["chg"] >= 0 else "PE", "Market Study (NIFTY)", f"GIFT {b['chg']:+.2f}%"), None
    strategy = str(eff.get("strategy_mode", "ANALYST"))
    if strategy == "AUTO":
        strategy = b["strategy"]
        if strategy == "WAIT":
            return None, f"Smart AUTO: WAIT ({b['swhy']})"
    if expiry_today("NIFTY") and vhm >= eff.get("expiry_cutoff", "14:00"):
        return None, "Expiry din cutoff ke baad entry nahi"
    lim = float(eff.get("range_exhaust_pct", 85) or 0)
    if lim > 0 and dc:
        days = {}
        for x in b["c5"]:
            if x["d"] < b["today"]:
                hl = days.setdefault(x["d"], [x["h"], x["l"]])
                hl[0], hl[1] = max(hl[0], x["h"]), min(hl[1], x["l"])
        past = list(days.values())[-5:]
        if len(past) >= 3:
            adr = sum(h - l for h, l in past) / len(past)
            used = (max(x["h"] for x in dc) - min(x["l"] for x in dc)) / adr * 100 if adr > 0 else 0
            LAB["trend_day"] = None
            if used >= lim:
                td = _trend_day_ok(b["chg"], b["dec"], b["tech"]) if eff.get("trend_day_on", True) else None
                if not td:
                    return None, f"📏 GIFT is Lab din me apni ausat chaal ka {round(used)}% chal chuka — der se entry = trap"
                LAB["trend_day"] = td   # 📏➡️ sirf trend ki disha, aadha risk (asli niyam)
    if strategy in ("ORB", "EMA_CROSS", "RSI_REV"):
        bt_bad = eff.get("bt_agent_on", True) and bt_study_get().get("res") and not bt_ok("NIFTY", strategy)
        sd = None if bt_bad else _strategy_dir_from(b["c5"], b["today"], strategy)
        if sd and b["dec"]["dir"] == ("BEAR" if sd > 0 else "BULL") and int(b["dec"].get("conf") or 0) >= ANALYST_VETO_CONF:
            return None, f"⚔️ {strategy} {'CALL' if sd > 0 else 'PUT'} bol raha, par Analyst ulta ({b['dec']['dir']} {b['dec']['conf']}%) — takraar me trade nahi (asli niyam)"
        if sd:
            dec = {"dir": "BULL" if sd > 0 else "BEAR", "conf": 100, "why": STRATEGIES[strategy].split(" (")[0]}
            label = strategy
        elif str(eff.get("strategy_mode")) == "AUTO" and b["dec"]["dir"] != "WAIT" and int(b["dec"].get("conf") or 0) >= int(eff.get("min_conf", 50) or 50) and not (
                eff.get("trend_guard_on", True) and _trend_against(b["dec"]["dir"], b["chg"], b["tech"])):
            dec = dict(b["dec"], why=b["dec"].get("why", "") + f" · {strategy} chup tha, Analyst ka signal")   # 🔀 asli niyam
            label = "Analyst"
        else:
            return None, f"{STRATEGIES.get(strategy, strategy).split(' (')[0]}: abhi signal nahi"
    else:
        dec = b["dec"]
        if dec["dir"] == "WAIT":
            return None, f"Super Analyst: WAIT ({dec.get('why', '')})"
        if int(dec.get("conf") or 0) < (MIN_CONF_FLOOR if eff.get("min_conf_auto", True) and b["regime"] == "TREND" else int(eff.get("min_conf", 50) or 50)):
            return None, f"🎚️ Analyst sirf {dec.get('conf', 0)}% — {eff.get('min_conf', 50)}% se kam bharosa (asli niyam)"
        if eff.get("trend_guard_on", True):
            tg = _trend_against(dec["dir"], b["chg"], b["tech"])
            if tg:
                return None, f"📉 Trend guard: GIFT {tg} — Analyst {dec['dir']} {dec.get('conf', 0)}% ke bawajood trade nahi"
        if strategy == "ANALYST_EMA":
            if eff.get("bt_agent_on", True) and bt_today_off("NIFTY", "ANALYST_EMA"):
                return None, "Backtest Agent: Analyst+EMA aaj band"
            t = b["tech"] or {}
            if not (t.get("ema9") and t.get("ema21")) or (t["ema9"] > t["ema21"]) != (dec["dir"] == "BULL"):
                return None, "Analyst + EMA ek saath nahi"
        label = "Analyst" if strategy.startswith("ANALYST") else strategy
    if LAB.get("trend_day") and dec["dir"] != LAB["trend_day"]:
        return None, f"📏➡️ Trend din: sirf {'CALL' if LAB['trend_day'] == 'BULL' else 'PUT'} (trend ki disha) — ulta signal chhoda"
    return ("CE" if dec["dir"] == "BULL" else "PE", f"{label} (Lab)", f"{label}: {dec['dir']} {dec.get('conf', 0)}% — {dec.get('why', '')}"
            + (" | 📏➡️ Trend din: aadha risk" if LAB.get("trend_day") else "")), None


def _lab_prem(g, k=0):
    return round(g * 0.004 * LAB_OTM[k][0], 2)


def _lab_new_pos(opt, strat, why, g, now, eff, parent=None, px=None, sl_px=None, tgt_px=None, k=0, symbol=None, delta=None, qty=None):
    atm = int(round((g - float(LAB["basis"] or 0)) / 50.0) * 50) + (50 * k if opt == "CE" else -50 * k)
    prem = round(px if px else _lab_prem(g, k), 2)
    sl_pct, tgt_pct, _t = get_effective_risk(eff)
    p = {"id": f"LAB{int(now * 1000)}{'P' if parent else ''}", "mode": "PAPER", "symbol": symbol or f"NIFTY {atm} {opt}",
         "delta": delta or LAB_OTM[k][1],
         "side": "CALL" if opt == "CE" else "PUT", "strategy": strat, "why": why[:220], "product": "MIS", "hold": "INTRADAY",
         "qty": int(qty or LOT_MAP["NIFTY"]), "entry_price": prem, "ltp": prem, "high_ltp": prem, "prem0": prem, "g0": g, "th": 0.0,
         "sl_price": sl_px if sl_px else round(prem * (1 - sl_pct / 100.0), 2), "target_price": tgt_px if tgt_px else round(prem * (1 + tgt_pct / 100.0), 2),
         "pnl": 0.0, "entry_time": now_ist().strftime("%H:%M:%S"), "open_ts": now, "vday": LAB["day"], "vhm": LAB["brain"].get("hm", "--")}
    if parent:
        p["pyr_parent"] = parent
    LAB["pos"].append(p)
    LAB["last_entry_ts"] = now
    LAB["dirty"] = True
    _lab_log(f"{'📈 PYRAMID +1 lot' if parent else ('👆 MANUAL' if strat == 'Manual Order' else '🤖 PAPER BUY')} {p['symbol']} x{p['qty']} @ ₹{prem} "
             f"| SL ₹{p['sl_price']} | Tgt ₹{p['target_price']} | Kyon: {why}", "SUCCESS")
    return p


def _lab_risk_room(eff, total):
    return _risk_room(eff, total, LAB["profit_lock"])


def _lab_close(p, reason, now):
    if p not in LAB["pos"]:
        return
    LAB["pos"].remove(p)
    p["exit_price"], p["exit_reason"] = p["ltp"], reason
    p["pnl"] = round((float(p["ltp"]) - float(p["entry_price"])) * int(p["qty"]), 2)
    _apply_charges(p)                                            # asli app ka kharcha hisaab (sirf p badalta hai)
    net = float(p["pnl"])
    LAB["pnl_day"] = round(LAB["pnl_day"] + net, 2)
    LAB["pnl_total"] = round(LAB["pnl_total"] + net, 2)
    LAB["wins" if net > 0 else "losses"] += 1
    LAB["closed"].insert(0, {"sym": p["symbol"], "side": p["side"], "qty": p["qty"], "entry": p["entry_price"], "exit": p["ltp"],
                             "gross": p.get("gross_pnl"), "charges": p.get("charges"), "pnl": net, "reason": reason, "open_time": p["entry_time"],
                             "exit_time": now_ist().strftime("%H:%M:%S"), "open_ts": p["open_ts"], "exit_ts": now, "strategy": p["strategy"],
                             "pyr": bool(p.get("pyr_parent")), "why": p.get("why", ""), "vday": p.get("vday"), "vhm": p.get("vhm")})
    del LAB["closed"][60:]
    _lab_log(f"EXIT {p['symbol']} @ ₹{p['ltp']} ({reason}) | P&L: ₹{net}", "SUCCESS" if net >= 0 else "WARN")
    # Cooling-off — asli _cooling_update jaisa (Manual trade nahi gina)
    if p.get("strategy") != "Manual Order":
        LAB["last_exit_ts"] = now
        eff = LAB["brain"].get("eff") or {}
        if net < 0 and _cool_counts(p, eff):   # chhote turant-kaate nuksaan nahi gine (asli jaisa)
            LAB["sl_streak"] += 1
            if LAB["sl_streak"] >= int(eff.get("cool_losses", 2)):
                mins = int(eff.get("cool_minutes", 45))
                LAB["cool_until"] = now + mins * 60
                LAB["sl_streak"] = 0
                _lab_log(f"🧊 Cooling-off: lagatar {eff.get('cool_losses', 2)} nuksaan — Lab AUTO {mins} min nayi entry nahi lega.", "WARN")
        elif net >= 0:   # sirf munafa ginti mitaye; chhota turant-kata nuksaan na gina jaye na mitaye
            LAB["sl_streak"] = 0


def _lab_close_all(reason, now):
    for p in [x for x in LAB["pos"] if not x.get("pyr_parent")] + [x for x in LAB["pos"] if x.get("pyr_parent")]:
        _lab_close(p, reason, now)


def _lab_tick(g, now, dt, moving):
    b = _lab_brain(now, g)
    eff = b["eff"]
    trend_now = b["regime"] == "TREND"
    # ---- naya Lab din (asli rollover_day_locked jaisa)
    if LAB["day"] != b["today"]:
        if LAB["pos"]:
            _lab_close_all("INTRADAY SQUARE-OFF (Lab din khatam)", now)
        LAB.update(day=b["today"], pnl_day=0.0, profit_lock=None, profit_peak=0.0, halt="", halt_why="", guard="", guard_why="", day_peak=0.0, ml_floor=None, sl_streak=0, cool_until=0)
        _lab_log("🌅 Naya Lab din shuru (GIFT session) — Lab ghadi 09:15 se. Aaj ka P&L 0.", "INFO")
    # ---- khule trade: bhav + asli _exit_rules
    _s, _t, eff_tsl = get_effective_risk(eff)
    open_ids = {str(x.get("id")) for x in LAB["pos"]}
    for p in list(LAB["pos"]):
        if moving:
            p["th"] = round(float(p.get("th", 0.0)) + float(p["prem0"]) * LAB_THETA_HR / 100 * dt / 3600, 4)
        side = 1.0 if p["symbol"].endswith("CE") else -1.0
        p["ltp"] = round(max(0.5, float(p["prem0"]) + float(p.get("delta", LAB_DELTA)) * (g - float(p["g0"])) * side - float(p["th"])), 2)
        p["high_ltp"] = max(float(p["high_ltp"]), p["ltp"])
        p["pnl"] = round((p["ltp"] - float(p["entry_price"])) * int(p["qty"]), 2)
        reason = _exit_rules(p, eff, trend_now, eff_tsl, now, open_ids, lambda sym: b["dec"], _lab_log, idx_px=b["spot"], regime=b["regime"])
        if reason:
            _lab_close(p, reason, now)
    # ---- Lab din ka 15:15 = asli market close: Intraday band, nayi entry nahi
    if b["hm"] >= eff.get("market_close", "15:15"):
        if LAB["pos"]:
            _lab_close_all("INTRADAY SQUARE-OFF (MARKET CLOSE)", now)
        return
    if not (LAB["set"]["on"] and LAB["set"]["auto_entry"]):
        return
    if LAB["halt"] == LAB["day"]:
        return
    # ---- din ka Profit Target / Profit Run / Max Loss (asli step_engine jaisa)
    total = round(LAB["pnl_day"] + sum(float(p["pnl"]) for p in LAB["pos"]), 2)
    day_tgt = float(eff.get("daily_profit_target", 1500.0))
    if LAB["profit_lock"] is not None:
        LAB["profit_peak"] = max(float(LAB["profit_peak"] or 0), total)
        LAB["profit_lock"] = max(float(LAB["profit_lock"]), round(LAB["profit_peak"] * 0.7, 2))
        stop = "munafa lock par aaya" if total <= LAB["profit_lock"] else ("TREND khatam / Risk Agent MANUAL" if not trend_now or not eff.get("_risk_agent") else None)
        if stop:
            _lab_close_all("PROFIT RUN BOOKED", now)
            LAB["halt"], LAB["profit_lock"], LAB["halt_why"] = LAB["day"], None, f"🚀 Profit Run band ({stop}) — ₹{total}"
            _lab_log(f"🚀 Profit Run band — {stop}. Is Lab din ka munafa ₹{total} bacha. Lab AUTO is din band.", "SUCCESS")
            return
    elif total >= day_tgt:
        if eff.get("_risk_agent") and trend_now:
            LAB["profit_peak"], LAB["profit_lock"] = total, round(max(day_tgt * 0.8, total * 0.7), 2)
            _lab_log(f"🚀 Target ₹{round(day_tgt)} poora! TREND — Profit Run chalu, ₹{LAB['profit_lock']} pakka lock.", "SUCCESS")
        else:
            _lab_close_all("DAILY TARGET HIT", now)
            LAB["halt"], LAB["halt_why"] = LAB["day"], f"🎯 Din ka Target poora (₹{total})"
            _lab_log(f"DAILY TARGET ACHIEVED (₹{total})! Lab AUTO is din band.", "SUCCESS")
            return
    if total <= -abs(float(eff.get("daily_max_loss", 500.0))):
        _lab_close_all("MAX LOSS KILL-SWITCH", now)
        LAB["halt"], LAB["halt_why"] = LAB["day"], f"🛑 Din ki Max Loss poori (₹{total})"
        _lab_log(f"KILL-SWITCH HIT (₹{total})! Lab AUTO is din band.", "ERROR")
        return
    rp = round(float(LAB["pnl_day"]), 2)   # 💰 guard sirf book hue munafe par (asli jaisa)
    LAB["day_peak"] = max(float(LAB.get("day_peak") or 0.0), rp)
    if eff.get("profit_guard_on", True) and LAB["profit_lock"] is None and LAB.get("guard") != LAB["day"]:
        pk, gbp = LAB["day_peak"], float(eff.get("day_giveback_pct", 40) or 40)
        if pk >= max(1000.0, day_tgt * 0.25) and rp <= round(pk * (1 - gbp / 100.0), 2):
            LAB["guard"] = LAB["day"]
            LAB["guard_why"] = f"💰 Munafa guard: book hua munafa sabse upar ₹{round(pk)}, {int(gbp)}% ghat kar ₹{rp} — nayi entry band (khule trade apne niyam se)"
            _lab_log(LAB["guard_why"] + ".", "SUCCESS")
    if LAB.get("guard") == LAB["day"]:
        return
    if not moving:
        return
    # ---- entry ke rok (asli kram)
    auto_open = [p for p in LAB["pos"] if p.get("strategy") != "Manual Order"]
    if now - LAB["last_entry_ts"] < 25.0 or len(auto_open) >= int(eff.get("max_open_positions", 2)):
        return
    if now < LAB["cool_until"]:
        _lab_log_every("cool", 600, f"🧊 Cooling-off chalu — {int((LAB['cool_until'] - now) // 60)} min baad Lab AUTO entry lega.")
        return
    n_today = sum(1 for c in LAB["closed"] if c.get("vday") == LAB["day"] and c.get("strategy") != "Manual Order" and not c.get("pyr")) + \
        sum(1 for p in LAB["pos"] if p.get("strategy") != "Manual Order" and not p.get("pyr_parent"))
    if n_today >= int(eff.get("max_trades_day", 6) or 6):
        _lab_log_every("mtd", 1800, f"🔢 Is Lab din {n_today} Auto trade ho gaye (seema) — aur nahi (asli niyam).")
        return
    lab_early = False
    if b["hm"] < str(eff.get("first_entry", "09:45")):
        d0 = b["dec"]
        if eff.get("early_entry_auto", True) and b["hm"] >= str(eff.get("early_from", EARLY_FROM)) and _early_ok(d0.get("dir"), int(d0.get("conf") or 0), b["chg"], b["tech"]):
            lab_early = True
        else:
            _lab_log_every("early", 900, f"🕘 Lab ghadi {b['hm']} — {eff.get('first_entry', '09:45')} se pehle sirf mazboot trade (asli niyam).")
            return
    last_entry = str(eff.get("last_entry", "14:45"))
    if b["hm"] >= last_entry:
        _lab_log_every("late", 900, f"🕒 Lab ghadi {b['hm']} — {last_entry} ke baad nayi entry nahi (asli niyam).")
        return
    gap = float(eff.get("reentry_gap_min", 5)) * 60
    if gap > 0 and now - LAB["last_exit_ts"] < gap and int((b["dec"] or {}).get("conf") or 0) < int(eff.get("recovery_conf", 75) or 75):
        return   # ⏳ gap ke beech sirf mazboot recovery trade (asli niyam)
    vs = vix_spike(eff)
    if vs:
        _lab_log_every("vix", 600, f"⚡ VIX 30 min me {vs}% uchhla — nayi entry ruki.", "WARN")
        return
    if eff.get("news_guard", True) and runtime["market_intel"].get("sentiment") == "HIGH_RISK":
        _lab_log_every("news", 600, f"⚠️ VIX {runtime['market_intel'].get('india_vix')} (20+) — tez halchal, nayi entry ruki (asli niyam).", "WARN")
        return
    # ---- Pyramid (asli _try_pyramid_locked ke niyam)
    if eff.get("pyramid_on", True) and trend_now:
        for p in list(LAB["pos"]):
            if p.get("strategy") == "Manual Order" or p.get("pyr_parent") or p.get("pyr_done") or now - float(p.get("pyr_try_ts", 0)) < 120:
                continue
            entry, ltp = float(p["entry_price"]), float(p["ltp"])
            if (ltp - entry) / entry * 100 < PYR_MIN_PROFIT or b["dec"]["dir"] != ("BULL" if p["symbol"].endswith("CE") else "BEAR"):
                continue
            p["pyr_try_ts"] = now
            add_sl = round(ltp * (1 - PYR_SL_PCT / 100.0), 2)
            sl = float(p["sl_price"])
            locked = (sl - entry) * int(p["qty"])
            add_risk = (ltp - max(add_sl, sl)) * LOT_MAP["NIFTY"]
            if locked < add_risk:
                _lab_log_every("pyr", 600, f"📈 Pyramid ruka: pakka munafa ₹{round(locked)} naye lot ke risk ₹{round(add_risk)} se kam.")
                continue
            p["pyr_done"] = True
            _lab_new_pos(p["symbol"].split()[-1], f"{p['strategy']} + Pyramid", f"📈 Pyramid: +{round((ltp - entry) / entry * 100, 1)}%, TREND + Analyst "
                         f"{b['dec']['dir']} {b['dec']['conf']}% sath (pakka ₹{round(locked)} ≥ risk ₹{round(add_risk)})", g, now, eff,
                         parent=p["id"], px=ltp, sl_px=max(add_sl, sl), symbol=p["symbol"], delta=p.get("delta"), tgt_px=max(float(p["target_price"]), round(ltp * (1 + get_effective_risk(eff)[1] / 100), 2)))
            return
    pick, why_not = _lab_pick(b)
    if not pick:
        LAB["last_entry_ts"] = now
        _lab_log_every("wait", 300, f"Trade nahi liya — {why_not}")
        return
    opt, strat, why = pick
    lab_same = [p for p in LAB["pos"] if p["symbol"].endswith(opt)]
    if lab_same and not (eff.get("best_pick_auto", True) and _same_ok(lab_same)):
        LAB["last_entry_ts"] = now
        dk_ = "|".join(sorted(str(p.get("id")) for p in LAB["pos"]))
        if LAB.get("dup_key") != dk_:   # ek khule trade par ek hi baar
            LAB["dup_key"] = dk_
            _lab_log(f"🔁 NIFTY {'CALL' if opt == 'CE' else 'PUT'} pehle se khula — usi disha me dobara entry nahi (pehla 3%+ munafe me + SL entry se upar ho tabhi doosri strike, pakke munafe jitne risk me; ya Pyramid).")
        return
    # Capital + risk-seema + total paisa — asli app ke wahi _risk_room / _fit_plan (ATM → SL tight → 1-2 strike OTM → chhodo)
    cap = max(1000.0, float(eff.get("daily_capital", 5000.0)))
    q = LOT_MAP["NIFTY"]
    sl_pct = get_effective_risk(eff)[0]

    def _pl(k):
        e = _lab_prem(g, k)
        return {"entry": e, "qty": q, "sl": round(e * (1 - sl_pct / 100.0), 2)}
    atm = int(round((g - float(LAB["basis"] or 0)) / 50.0) * 50)
    base_sym = f"NIFTY {atm} {opt}"
    k0, plan0 = 0, _pl(0)
    if plan0["entry"] * q > cap and eff.get("budget_strike", True):     # asli build_entry: ATM capital se bahar → OTM
        for k in ((1,) if expiry_today("NIFTY") else (1, 2)):
            if _pl(k)["entry"] * q <= cap and _pl(k)["entry"] >= BUDGET_MIN_PREMIUM:
                k0, plan0 = k, _pl(k)
                break
    base_sym = f"NIFTY {atm + (50 * k0 if opt == 'CE' else -50 * k0)} {opt}"
    room = _lab_risk_room(eff, total)
    lab_open_risk = sum(max(0.0, float(p["ltp"]) - float(p["sl_price"])) * int(p["qty"]) for p in LAB["pos"])
    room = min(room, abs(float(eff.get("daily_max_loss", 500) or 500)) + total - lab_open_risk) * (0.5 if lab_early else 1.0) * (0.5 if LAB.get("trend_day") else 1.0)
    if lab_same:
        room = min(room, _same_locked(lab_same))   # 🔒 doosri strike: risk pehle ke pakke munafe tak (asli jaisa)
    inv_open = sum(float(p["entry_price"]) * int(p["qty"]) for p in LAB["pos"])
    if eff.get("best_pick_auto", True):
        # 🎯 asli app jaisa: ATM / 1-2 OTM me sabse zyada andazan munafa (Lab model me ITM nahi)
        pw = _win_prob(int(b["dec"].get("conf") or 0), "NIFTY")
        mv = float(g) * 0.004
        tg_pct = get_effective_risk(eff)[1]
        used = {p["symbol"] for p in lab_same}
        cands, tried = [], []
        for kk in ((0, 1) if expiry_today("NIFTY") else ((0, 1, 2) if lab_same else (0, 1, 2) + EV_FAR)):
            sym_k = f"NIFTY {atm + (50 * kk if opt == 'CE' else -50 * kk)} {opt}"
            pl = _pl(kk)
            if sym_k in used or pl["entry"] < BUDGET_MIN_PREMIUM:
                continue
            r, wn = _best_lots(dict(pl, tgt=round(pl["entry"] * (1 + tg_pct / 100.0), 2)), kk, room, inv_open, cap, pw, mv,
                               int(eff.get("max_lots_auto", 5) or 5), delta=LAB_OTM[kk][1])
            if r:
                cands.append((r, sym_k))
            else:
                tried.append(f"{sym_k.split()[1]}: {wn}")
        good = sorted([c for c in cands if _ev_ok(c[0])], key=lambda c: -c[0]["ev"])
        if not good:
            LAB["last_entry_ts"] = now
            if cands:
                bb = max(cands, key=lambda c: c[0]["ev"])
                _lab_log_every("ev", 300, f"🎯 Trade nahi liya — munafa andaza kam: {bb[1]} munafa ~₹{bb[0]['gain']} / risk ₹{bb[0]['risk']}, jeet ~{bb[0]['p']}% (asli niyam).")
            else:
                _lab_log_every("risk", 300, f"🛡️ Trade nahi liya — risk-seema: {'; '.join(tried[:3]) or 'fit nahi'} (asli niyam).", "WARN")
            return
        r, sym2 = good[0]
        kn = EV_KN.get(r["k"], "")
        why2 = (f"{why} | 🎯 {len(cands)} strike tole — sabse zyada munafa: {sym2} ({kn}, ₹{round(r['plan']['entry'])}) × {r.get('lots', 1)} lot — munafa ~₹{r['gain']} / risk ₹{r['risk']}, jeet ~{r['p']}%"
                + (f" | 🛡️ {r['note']}" if r["note"] else "") + (f" | ➕ pehla trade {SAME_IDX_PROFIT:g}%+ munafe me — alag strike" if lab_same else ""))
        _lab_new_pos(opt, strat, why2, g, now, eff, k=r["k"], symbol=sym2, sl_px=r["plan"]["sl"], qty=int(r["plan"]["qty"]))
        return

    def _alt(k):
        kk = k0 + k
        if kk > 2 or _pl(kk)["entry"] < BUDGET_MIN_PREMIUM:
            return None
        return (f"NIFTY {atm + (50 * kk if opt == 'CE' else -50 * kk)} {opt}", _pl(kk))
    plan2, sym2, note = _fit_plan(eff, base_sym, plan0, room, inv_open, cap, _alt)
    if not plan2:
        LAB["last_entry_ts"] = now
        _lab_log_every("risk", 300, f"🛡️ Trade nahi liya — risk-seema: {note} (asli niyam).", "WARN")
        return
    kk = abs(int(sym2.split()[1]) - atm) // 50
    p = _lab_new_pos(opt, strat, f"{why}" + (f" | 🛡️ {note}" if note else "") + (f" | 💰 {k0} strike OTM (capital)" if k0 else ""),
                     g, now, eff, k=kk, symbol=sym2, sl_px=plan2["sl"])


def _lab_snapshot():
    keys = ("set", "cfg", "cfg_copied", "pos", "closed", "day", "pnl_day", "pnl_total", "wins", "losses", "last_exit_ts", "sl_streak", "cool_until",
            "profit_lock", "profit_peak", "halt", "halt_why", "guard", "guard_why", "logs", "basis", "sessions", "sess_live")
    snap = {k: LAB[k] for k in keys}
    snap["saved_at"] = time.time()
    LAB["saved"], LAB["dirty"] = time.time(), False
    return json.loads(json.dumps(snap))


def _lab_basis_update(now, g):
    """GIFT − NIFTY ka farq (basis) — market khula ho tab asli NIFTY bhav se naapa (sirf padhna)."""
    n = float(runtime["ticks"].get("NIFTY") or 0)
    if n > 0 and price_frozen_secs("NIFTY") < 120 and is_market_session(db_get("settings", DEFAULT_SETTINGS))[0]:
        b = g - n
        LAB["basis"] = round(b if LAB["basis"] is None else float(LAB["basis"]) * 0.9 + b * 0.1, 2)
    elif LAB["basis"] is None:
        LAB["basis"] = 0.0
        t_n = PRICE_MOVE.get("NIFTY", 0.0)
        if n > 0 and t_n and GIFT_HIST:
            ts, gp = min(GIFT_HIST, key=lambda x: abs(x[0] - t_n))
            if abs(ts - t_n) < 900:
                LAB["basis"] = round(float(gp) - n, 2)        # market band hote samay GIFT − NIFTY


def _lab_step(now, px, msg, last):
    """Lab ka ek kadam (LAB_LOCK ke andar bulao). Lautata: (snap, m1) — DB me lock ke bahar likhna."""
    snap, m1 = None, None
    g = LAB["g"]
    g["msg"] = msg
    if px:
        if g["ltp"] != px:
            g["move_at"] = now
        g.update(ltp=px, at=now)
        mb = int(now // 60 * 60)
        if LAB["m1"] and LAB["m1"][-1][0] == mb:
            r = LAB["m1"][-1]
            r[2], r[3], r[4] = max(r[2], px), min(r[3], px), px
        else:
            LAB["m1"].append([mb, px, px, px, px])
            del LAB["m1"][:-4320]
        _lab_basis_update(now, px)
    still = now - g["move_at"]
    moving = bool(g["ltp"]) and still < LAB_STILL_SEC
    if not moving and LAB["sess_live"] and g["ltp"] and _gift_hours() and still < LAB_STILL_IN_SESS:
        # GIFT ke chalu ghante me bhav thodi der ruka = feed ki der — session band maan kar trade nahi kaatte; nayi entry ruki rahegi
        _lab_log_every("stale", 600, f"⏸️ GIFT bhav {int(still // 60)} min se nahi badla (GIFT ka samay chalu) — feed der maan rahe hain: khule trade chalte rahenge, nayi entry ruki.")
        moving = None
    if moving and not LAB["sess_live"]:
        LAB["sess_live"] = True
        LAB["sessions"].append(now)
        del LAB["sessions"][:-12]
        _lab_log("🔔 GIFT session chalu (bhav hil raha) — Lab ghadi 09:15 se.")
    elif moving is False and LAB["sess_live"] and (g["ltp"] or now - APP_START_TS > LAB_STILL_SEC):
        # (restart ke turant baad GIFT bhav aane se pehle "session band" maan kar khule Lab trade nahi kaatte)
        LAB["sess_live"] = False
        if LAB["pos"]:
            _lab_close_all("INTRADAY SQUARE-OFF (GIFT session band)", now)
        _lab_log("🔕 GIFT 10 min se nahi hila — session band. Agla session shuru hone par Lab phir chalega.")
    if g["ltp"] and now - g["at"] < 90 and LAB["sess_live"]:
        _lab_tick(float(g["ltp"]), now, min(60.0, now - last), moving)
    last = now
    if LAB["dirty"] or now - LAB["saved"] > 120:
        snap = _lab_snapshot()
    if now - LAB["m1_saved"] > 900:
        LAB["m1_saved"] = now
        m1 = [list(x) for x in LAB["m1"]]
    return snap, m1


def gift_lab_loop():
    last = time.time()
    if LAB["sess_live"] and time.time() - LAB["saved_at"] > LAB_STILL_SEC:
        LAB["sess_live"] = False                                 # server der tak band raha — purana session khatam
    while True:
        snap, m1 = None, None
        try:
            now = time.time()
            if not (LAB["set"]["on"] or LAB["pos"] or now - LAB["view"] < 180):
                last = now
                time.sleep(10)
                continue
            px, msg = None, "app feed ka intezaar"
            app_fresh = GIFT.get("ltp") and now - float(GIFT.get("at") or 0) < 180
            mkt_open = is_market_session(db_get("settings", DEFAULT_SETTINGS))[0]
            if not mkt_open and now >= _LAB_HTTP.get("next", 0):
                px, msg = _lab_fetch_gift()        # sirf raat/band market me, aur ruk-ruk kar — NSE par bojh nahi
                if px is None:
                    _LAB_HTTP["fail"] = min(int(_LAB_HTTP.get("fail", 0)) + 1, 5)
                    _LAB_HTTP["next"] = now + 30 * (2 ** _LAB_HTTP["fail"])     # 403 par 60s → 120s → ... 960s
                else:
                    _LAB_HTTP["fail"], _LAB_HTTP["next"] = 0, now + 30
            if px is None and app_fresh:
                px, msg = float(GIFT["ltp"]), "OK (app feed se padha)"   # sirf padhna — app ki feed ko nahi chhuta
            with LAB_LOCK:
                snap, m1 = _lab_step(now, px, msg, last)
            last = now
            if snap:
                db_set("gift_lab", snap)
            if m1:
                db_set("gift_lab_m1", m1)
        except Exception as e:
            print(f"GIFT Lab error: {type(e).__name__}: {e}")
        time.sleep(LAB_TICK)


@app.route("/api/lab", methods=["GET"])
@auth_required
def api_lab():
    now = time.time()
    with LAB_LOCK:
        LAB["view"] = now
        b, g = LAB["brain"] or {}, LAB["g"]
        eff = b.get("eff") or {}
        keys = LAB_CFG_KEYS
        unreal = round(sum(float(p["pnl"]) for p in LAB["pos"]), 2)
        tot = LAB["wins"] + LAB["losses"]
        cand = None
        if request.args.get("c") == "1":
            cand = [{"time": t, "open": o, "high": h, "low": l, "close": c} for t, o, h, l, c in LAB["m1"] if t >= now - 8 * 3600]
        dec = b.get("dec") or {}
        return jsonify({"ok": True, "set": LAB["set"], "cfg": LAB["cfg"], "cfg_copied": LAB["cfg_copied"], "agent_keys": RISK_AGENT_KEYS,
                        "strategies": STRATEGIES, "candles": cand,
                        "gift": {"ltp": g["ltp"], "age": int(now - g["at"]) if g["at"] else None, "moving": LAB["sess_live"], "msg": g["msg"],
                                 "basis": LAB["basis"], "spot": b.get("spot")},
                        "clock": {"hm": b.get("hm"), "live": LAB["sess_live"]},
                        "brain": {"dir": dec.get("dir"), "conf": dec.get("conf"), "why": dec.get("why"), "votes": dec.get("votes"),
                                  "strategy": b.get("strategy"), "regime": b.get("regime"), "swhy": b.get("swhy"), "rwhy": b.get("rwhy"),
                                  "tech": b.get("tech"), "chg": b.get("chg")},
                        "eff": {k: eff.get(k) for k in keys}, "agent": bool(eff.get("_risk_agent")),
                        "pos": LAB["pos"], "closed": LAB["closed"][:30], "logs": LAB["logs"][:30], "halt": LAB["halt"] == LAB["day"] and bool(LAB["day"]),
                        "halt_why": LAB.get("halt_why") if LAB["halt"] == LAB["day"] else (LAB.get("guard_why") if LAB.get("guard") == LAB["day"] else ""),
                        "cool_left": max(0, int(LAB["cool_until"] - now)), "gap_left": max(0, int(float(eff.get("reentry_gap_min", 5) or 0) * 60 - (now - LAB["last_exit_ts"]))),
                        "pnl": {"day": LAB["pnl_day"], "total": LAB["pnl_total"], "open": unreal, "wins": LAB["wins"], "losses": LAB["losses"],
                                "rate": round(LAB["wins"] * 100 / tot, 1) if tot else None}})


@app.route("/api/lab/settings", methods=["POST"])
@auth_required
def api_lab_settings():
    d = request.json or {}
    with LAB_LOCK:
        for k in LAB_SET_DEF:
            if k in d:
                LAB["set"][k] = bool(d[k])
        _lab_log(f"⚙️ Lab: {', '.join(f'{k}={bool(v)}' for k, v in d.items() if k in LAB_SET_DEF)}")
        snap = _lab_snapshot()
    db_set("gift_lab", snap)
    return jsonify({"ok": True, "set": snap["set"]})


@app.route("/api/lab/cfg", methods=["POST"])
@auth_required
def api_lab_cfg():
    """Sirf Lab ki setting. Asli db "settings" ko kabhi nahi likhta."""
    d = request.json or {}
    errors = []
    with LAB_LOCK:
        c = dict(LAB["cfg"])
        if d.get("copy_real"):
            c = _lab_cfg_from_real()
            LAB["cfg_copied"] = now_ist().strftime("%d %b %H:%M")
        for k in LAB_CFG_NUM:
            if k in d:
                lo, hi = _NUM_RULES[k]
                try:
                    v = float(d[k])
                    if not lo <= v <= hi:
                        raise ValueError
                    c[k] = int(v) if k in ("max_open_positions", "cool_losses") else v
                except (TypeError, ValueError):
                    errors.append(f"{k} ({lo}-{hi})")
        for k in LAB_CFG_BOOL:
            if k in d:
                c[k] = bool(d[k])
        for k in LAB_CFG_HM:
            if k in d:
                if _HM.match(str(d[k])):
                    c[k] = str(d[k])
                else:
                    errors.append(f"{k} (HH:MM)")
        if "strategy_mode" in d:
            if str(d["strategy_mode"]) in STRATEGIES:
                c["strategy_mode"] = str(d["strategy_mode"])
            else:
                errors.append("strategy_mode")
        if float(c.get("daily_max_loss", 500)) > float(c.get("daily_capital", 5000)):
            errors.append("Max Loss capital se zyada nahi ho sakta")
        if errors:
            return jsonify({"ok": False, "error": "Galat value: " + ", ".join(errors)}), 400
        LAB["cfg"] = c
        _lab_log("📋 Lab setting asli setting se copy ki (aage dono alag)" if d.get("copy_real") else
                 "⚙️ Lab setting badli: " + ", ".join(f"{k}={d[k]}" for k in d if k in LAB_CFG_KEYS)[:180])
        snap = _lab_snapshot()
    db_set("gift_lab", snap)
    return jsonify({"ok": True, "cfg": snap["cfg"]})


@app.route("/api/lab/trade", methods=["POST"])
@auth_required
def api_lab_trade():
    side = str((request.json or {}).get("side", "")).upper()
    if side not in ("CALL", "PUT"):
        return jsonify({"ok": False, "error": "CALL ya PUT chunein"}), 400
    now = time.time()
    with LAB_LOCK:
        g = LAB["g"]
        LAB["view"] = now
        if not g["ltp"] or now - g["at"] > 90 or not LAB["sess_live"]:
            return jsonify({"ok": False, "error": "GIFT abhi chal nahi raha / taza bhav nahi — 20 sec ruk kar dobara."}), 400
        eff = (LAB["brain"] or {}).get("eff") or {**DEFAULT_SETTINGS, **LAB["cfg"]}
        opt = "CE" if side == "CALL" else "PE"
        p = _lab_new_pos(opt, "Manual Order", "Aapne khud liya (Lab)", float(g["ltp"]), now, eff)
        snap = _lab_snapshot()
    db_set("gift_lab", snap)
    return jsonify({"ok": True, "pos": p})


@app.route("/api/lab/exit", methods=["POST"])
@auth_required
def api_lab_exit():
    pid = (request.json or {}).get("id")
    now = time.time()
    with LAB_LOCK:
        ps = [p for p in LAB["pos"] if pid == "ALL" or p["id"] == pid]
        for p in [x for x in ps if not x.get("pyr_parent")] + [x for x in ps if x.get("pyr_parent")]:
            _lab_close(p, "MANUAL EXIT", now)
        snap = _lab_snapshot()
    db_set("gift_lab", snap)
    return jsonify({"ok": True, "n": len(ps)})


@app.route("/api/lab/reset", methods=["POST"])
@auth_required
def api_lab_reset():
    with LAB_LOCK:
        LAB.update(pos=[], closed=[], pnl_day=0.0, pnl_total=0.0, wins=0, losses=0, last_exit_ts=0.0, sl_streak=0, cool_until=0.0,
                   profit_lock=None, profit_peak=0.0, halt="", halt_why="", guard="", guard_why="", day_peak=0.0, logs=[], ml_floor=None)
        _lab_log("🧹 Lab reset — trade aur P&L saaf (GIFT data aur setting waisi hi)")
        snap = _lab_snapshot()
    db_set("gift_lab", snap)
    return jsonify({"ok": True})


if __name__ == "__main__":
    ensure_background_threads()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 8000)), debug=False)
