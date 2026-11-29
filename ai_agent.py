import os
import requests

class VajraMultiRoleAgent:
    """
    Role 1: Market Momentum & Execution Speed Optimizer
    Role 2: Zero-Data App Auditor (Connect/Disconnect Gemini Cloud anytime)
    """

    @staticmethod
    def build_sanitized_audit_payload(runtime_meta: dict) -> dict:
        """
        STRICT PRIVACY SHIELD:
        Sirf app ki technical health aur kamiyan collect karta hai.
        Koi bhi Demat key, PIN, Mobile, ya P&L data ismein nahi hota.
        """
        return {
            "app_version": runtime_meta.get("app_version", "v2.5.0"),
            "error_log_count": int(runtime_meta.get("error_count", 0)),
            "warn_log_count": int(runtime_meta.get("warn_count", 0)),
            "db_backend": runtime_meta.get("db_backend", "Firebase"),
            "keep_alive_active": bool(runtime_meta.get("keep_alive_active", True)),
            "auto_mode_armed": bool(runtime_meta.get("auto_armed", False)),
            "vix_level": runtime_meta.get("vix_level", "NORMAL")
        }

    @staticmethod
    def run_gemini_cloud_audit(enabled: bool, runtime_meta: dict) -> dict:
        if not enabled:
            return {
                "ok": False,
                "connected": False,
                "report": "Gemini Cloud Agent abhi DISCONNECTED hai. Audit ke liye switch ON karein."
            }

        api_key = os.environ.get("GEMINI_API_KEY", "").strip()
        if not api_key:
            return {
                "ok": False,
                "connected": False,
                "report": "Render Environment mein GEMINI_API_KEY set nahi hai."
            }

        safe_payload = VajraMultiRoleAgent.build_sanitized_audit_payload(runtime_meta)
        prompt = (
            "You are an app-quality auditor for an Indian trading APK. "
            "Review ONLY this sanitized technical status (no user data exists here) "
            "and list 3 short, practical improvements in Hinglish to make the APK more professional and faster: "
            f"{safe_payload}"
        )

        try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
            r = requests.post(
                url,
                json={"contents": [{"parts": [{"text": prompt}]}]},
                timeout=12
            )
            if r.status_code == 200:
                text = r.json()["candidates"][0]["content"]["parts"][0]["text"]
                return {"ok": True, "connected": True, "report": text, "sent_data": safe_payload}
            return {"ok": False, "connected": True, "report": f"Gemini Cloud Error: HTTP {r.status_code}"}
        except Exception as e:
            return {"ok": False, "connected": True, "report": f"Connection Error: {str(e)[:80]}"}

    @staticmethod
    def fast_market_signal(ticks: dict, tick_changes: dict, vix: float) -> dict:
        """Fast Market Reader: best momentum index aur direction suggest karta hai."""
        best_inst = "NIFTY"
        best_chg = 0.0
        for inst in ("NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX"):
            chg = float(tick_changes.get(inst, 0.0))
            if abs(chg) > abs(best_chg):
                best_chg = chg
                best_inst = inst

        direction = "CE" if best_chg >= 0 else "PE"
        speed_mode = "FAST_SCALP" if (vix < 18.0 and abs(best_chg) >= 0.20) else "CAUTIOUS"
        return {
            "best_index": best_inst,
            "direction": direction,
            "momentum_pct": best_chg,
            "execution_mode": speed_mode
        }
