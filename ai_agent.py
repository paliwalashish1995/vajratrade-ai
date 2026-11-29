import os
import requests

class VajraMultiRoleAgent:
    """
    Role 1: Market Momentum & Execution Speed Optimizer
    Role 2: Zero-Data Multi-AI Auditor (Gemini AI / Gemini Cloud / Claude AI)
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
    def run_cloud_audit(enabled: bool, provider: str, runtime_meta: dict) -> dict:
        if not enabled:
            return {
                "ok": False,
                "connected": False,
                "report": "AI Cloud Agent abhi DISCONNECTED hai. Audit ke liye switch ON karein."
            }

        safe_payload = VajraMultiRoleAgent.build_sanitized_audit_payload(runtime_meta)
        prompt = (
            "You are an app-quality auditor for an Indian trading APK. "
            "Review ONLY this sanitized technical status (no user data exists here) "
            "and list 3 short, practical improvements in Hinglish to make the APK more professional and faster: "
            f"{safe_payload}"
        )

        # 1. GEMINI AI (Google AI Studio - Free Tier)
        if provider == "gemini_ai":
            api_key = os.environ.get("GEMINI_API_KEY", "").strip()
            if not api_key:
                return {"ok": False, "connected": False, "report": "Render par GEMINI_API_KEY set nahi hai."}
            try:
                url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={api_key}"
                r = requests.post(url, json={"contents": [{"parts": [{"text": prompt}]}]}, timeout=12)
                if r.status_code == 200:
                    text = r.json()["candidates"][0]["content"]["parts"][0]["text"]
                    return {"ok": True, "connected": True, "provider": "Gemini AI", "report": text}
                return {"ok": False, "connected": True, "report": f"Gemini AI Error: HTTP {r.status_code}"}
            except Exception as e:
                return {"ok": False, "connected": True, "report": f"Gemini AI Error: {str(e)[:80]}"}

        # 2. GEMINI CLOUD (Vertex AI Endpoint)
        elif provider == "gemini_cloud":
            endpoint = os.environ.get("VERTEX_AI_ENDPOINT", "").strip()
            token = os.environ.get("VERTEX_AI_TOKEN", "").strip()
            if not (endpoint and token):
                return {"ok": False, "connected": False, "report": "Render par VERTEX_AI_ENDPOINT aur VERTEX_AI_TOKEN set nahi hai."}
            try:
                r = requests.post(
                    endpoint,
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    json={"contents": [{"role": "user", "parts": [{"text": prompt}]}]},
                    timeout=12
                )
                if r.status_code == 200:
                    text = r.json()["candidates"][0]["content"]["parts"][0]["text"]
                    return {"ok": True, "connected": True, "provider": "Gemini Cloud", "report": text}
                return {"ok": False, "connected": True, "report": f"Gemini Cloud Error: HTTP {r.status_code}"}
            except Exception as e:
                return {"ok": False, "connected": True, "report": f"Gemini Cloud Error: {str(e)[:80]}"}

        # 3. CLAUDE AI (Anthropic)
        elif provider == "claude_ai":
            api_key = os.environ.get("CLAUDE_API_KEY", "").strip()
            if not api_key:
                return {"ok": False, "connected": False, "report": "Render par CLAUDE_API_KEY set nahi hai."}
            try:
                r = requests.post(
                    "https://api.anthropic.com/v1/messages",
                    headers={
                        "x-api-key": api_key,
                        "anthropic-version": "2023-06-01",
                        "content-type": "application/json"
                    },
                    json={
                        "model": "claude-3-5-haiku-latest",
                        "max_tokens": 350,
                        "messages": [{"role": "user", "content": prompt}]
                    },
                    timeout=12
                )
                if r.status_code == 200:
                    text = r.json()["content"][0]["text"]
                    return {"ok": True, "connected": True, "provider": "Claude AI", "report": text}
                return {"ok": False, "connected": True, "report": f"Claude AI Error: HTTP {r.status_code}"}
            except Exception as e:
                return {"ok": False, "connected": True, "report": f"Claude AI Error: {str(e)[:80]}"}

        return {"ok": False, "connected": False, "report": "Invalid AI Provider selected."}

    @staticmethod
    def fast_market_signal(ticks: dict, tick_changes: dict, vix: float) -> dict:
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
        
