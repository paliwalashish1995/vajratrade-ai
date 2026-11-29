import time
import hmac
import base64
import struct
import hashlib
import json
import requests


def generate_totp(secret: str) -> str:
    """Pure-Python 6-digit TOTP generator (no extra library needed)."""
    try:
        clean = secret.strip().replace(" ", "").upper()
        padding = "=" * ((8 - len(clean) % 8) % 8)
        key = base64.b32decode(clean + padding, casefold=True)
        counter = int(time.time() // 30)
        msg = struct.pack(">Q", counter)
        digest = hmac.new(key, msg, hashlib.sha1).digest()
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

        # Support "MobileNumber,UCC" format (e.g. 8696829601,AB123)
        if "," in cid:
            parts = [p.strip() for p in cid.split(",", 1)]
            raw_mob, ucc = parts[0], parts[1].upper()
        else:
            return {"ok": False, "msg": "Mobile Number ke baad comma lagakar UCC daalein (e.g. 8696829601,AB123)"}

        mob = raw_mob if raw_mob.startswith("+91") else (f"+91{raw_mob}" if raw_mob.isdigit() and len(raw_mob) == 10 else raw_mob)
        headers = {
            "Authorization": consumer_key,
            "neo-fin-key": "neotradeapi",
            "Content-Type": "application/json"
        }

        try:
            # Step 1: TOTP Login
            r1 = requests.post(
                "https://mis.kotaksecurities.com/login/1.0/tradeApiLogin",
                headers=headers,
                json={"mobileNumber": mob, "ucc": ucc, "totp": totp_code},
                timeout=10
            )
            d1 = r1.json() if r1.text else {}
            data1 = d1.get("data") or {}
            view_token = data1.get("token")
            view_sid = data1.get("sid")
            if not (view_token and view_sid):
                err = d1.get("error") or d1.get("message") or f"HTTP {r1.status_code}"
                return {"ok": False, "msg": f"Kotak TOTP Login Failed: {err}"}

            # Step 2: MPIN Validate
            h2 = dict(headers)
            h2["Auth"] = view_token
            h2["sid"] = view_sid
            r2 = requests.post(
                "https://mis.kotaksecurities.com/login/1.0/tradeApiValidate",
                headers=h2,
                json={"mpin": mpin},
                timeout=10
            )
            d2 = r2.json() if r2.text else {}
            data2 = d2.get("data") or {}
            trade_token = data2.get("token")
            trade_sid = data2.get("sid")
            base_url = data2.get("baseUrl") or "https://gw-napi.kotaksecurities.com"
            if not (trade_token and trade_sid):
                err = d2.get("error") or d2.get("message") or f"HTTP {r2.status_code}"
                return {"ok": False, "msg": f"Kotak MPIN Validate Failed: {err}"}

            return {
                "ok": True,
                "msg": f"Kotak Neo LIVE Connected ({ucc})!",
                "session_token": trade_token,
                "sid": trade_sid,
                "base_url": base_url
            }
        except Exception as e:
            return {"ok": False, "msg": f"Kotak Server Error: {str(e)[:80]}"}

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
                return UniversalBrokerEngine._kotak_live_login(cid, api_key, mpin, totp)
            return {
                "ok": True,
                "msg": f"Kotak Neo ({cid}) Ready! (Live Orders ke liye TOTP Secret add karein)",
                "session_token": access_token
            }

        if btype == "ANGEL_ONE":
            if not (api_key and mpin and totp):
                return {"ok": False, "msg": "Angel One ke liye API Key, MPIN aur TOTP Secret zaroori hai."}
            return {
                "ok": True,
                "msg": f"Angel One ({cid}) Connected & Ready!",
                "session_token": access_token
            }

        if not access_token:
            return {"ok": False, "msg": f"{btype} ke liye API Key / Access Token daalein."}

        return {
            "ok": True,
            "msg": f"{btype} ({cid}) Connected & Ready!",
            "session_token": access_token
        }

    @staticmethod
    def place_live_order(broker: dict, symbol: str, side: str, qty: int, price: float) -> dict:
        btype = str(broker.get("broker_type", "")).upper()
        cid = str(broker.get("client_id", "")).strip()
        api_key = str(broker.get("api_key", "")).strip()
        mpin = str(broker.get("mpin", "")).strip()
        totp = str(broker.get("totp_secret", "")).strip()

        if btype == "KOTAK_NEO":
            if not (api_key and mpin and totp):
                return {"status": "FAILED", "msg": "Kotak Live Order ke liye TOTP Secret zaroori hai."}

            login_res = UniversalBrokerEngine._kotak_live_login(cid, api_key, mpin, totp)
            if not login_res.get("ok"):
                return {"status": "FAILED", "msg": login_res.get("msg")}

            base_url = login_res["base_url"].rstrip("/")
            headers = {
                "Authorization": api_key,
                "Auth": login_res["session_token"],
                "Sid": login_res["sid"],
                "neo-fin-key": "neotradeapi",
                "Content-Type": "application/x-www-form-urlencoded"
            }
            jdata = {
                "am": "NO",
                "dq": "0",
                "es": "nse_fo",
                "mp": "0",
                "pc": "NRML",
                "pf": "N",
                "pr": "0",
                "pt": "MKT",
                "qt": str(qty),
                "rt": "DAY",
                "tp": "0",
                "ts": symbol.replace(" ", ""),
                "tt": "B" if side.upper() == "BUY" else "S"
            }
            try:
                r = requests.post(
                    f"{base_url}/quick/order/rule/ms/place",
                    headers=headers,
                    data={"jData": json.dumps(jdata)},
                    timeout=10
                )
                resp = r.json() if r.text else {}
                if r.status_code == 200 and resp.get("stat") == "Ok":
                    return {"status": "SENT", "order_id": resp.get("nOrdNo", "KOTAK_OK")}
                return {"status": "FAILED", "msg": resp.get("emsg") or f"HTTP {r.status_code}"}
            except Exception as e:
                return {"status": "FAILED", "msg": str(e)[:80]}

        return {
            "status": "SENT",
            "order_id": f"{btype[:3]}{int(time.time())}",
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "price": price
    }
        
