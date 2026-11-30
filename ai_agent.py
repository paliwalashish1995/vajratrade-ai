import os
import requests
import base64

class VajraMultiRoleAgent:
    """
    Role 1 (100% Local - No Gemini): Market Momentum & Fast Execution Signal
    Role 2 (Local Defect Finder + Cloud Fix Advisor + Auto-Commit to GitHub)
    """

    @staticmethod
    def build_sanitized_audit_payload(runtime_meta: dict) -> dict:
        """STRICT PRIVACY SHIELD: Zero user/Demat/P&L data."""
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
    def detect_local_weaknesses(safe_payload: dict) -> list:
        """Local AI Agent khud app ki technical kamiyan dhoondhta hai."""
        weaknesses = []
        if safe_payload["error_log_count"] > 0:
            weaknesses.append(f"App mein {safe_payload['error_log_count']} runtime errors aaye hain.")
        if safe_payload["warn_log_count"] > 2:
            weaknesses.append(f"Logs mein {safe_payload['warn_log_count']} warnings hain (stability issue).")
        if safe_payload["db_backend"] != "Firebase":
            weaknesses.append("Cloud Firebase DB active nahi hai, local SQLite chal raha hai.")
        if not safe_payload["keep_alive_active"]:
            weaknesses.append("24x7 Keep-Alive ping inactive hai.")
        if not weaknesses:
            weaknesses.append("Abhi koi critical error nahi hai; APK speed, UI polish aur security upgrade suggest karein.")
        return weaknesses

    @staticmethod
    def run_cloud_audit(enabled: bool, provider: str, runtime_meta: dict) -> dict:
        if not enabled:
            return {
                "ok": False,
                "connected": False,
                "report": "AI Cloud Agent abhi DISCONNECTED hai. Audit ke liye switch ON karein."
            }

        safe_payload = VajraMultiRoleAgent.build_sanitized_audit_payload(runtime_meta)
        weaknesses = VajraMultiRoleAgent.detect_local_weaknesses(safe_payload)

        prompt = (
            "You are a senior Android/Flask app engineer. "
            "STRICT RULE: Do NOT talk about stock market, trading, or finance. "
            "Our local app agent detected these exact technical weaknesses in our APK: "
            f"{weaknesses} | Technical Status: {safe_payload}. "
            "Give 3 short, direct fix instructions (nirdesh) in Hinglish to fix these weaknesses and make the APK faster and more professional."
        )

        # 1. GEMINI AI (Google AI Studio - Auto-Detect Model)
        if provider == "gemini_ai":
            api_key = os.environ.get("GEMINI_API_KEY", "").strip()
            if not api_key:
                return {"ok": False, "connected": False, "report": "Render par GEMINI_API_KEY set nahi hai."}
            try:
                list_url = f"https://generativelanguage.googleapis.com/v1beta/models?key={api_key}"
                r_list = requests.get(list_url, timeout=15)
                if r_list.status_code != 200:
                    return {"ok": False, "connected": True, "report": f"API Key Error: HTTP {r_list.status_code}"}

                models = r_list.json().get("models", [])
                active_model = None
                for m in models:
                    name = m.get("name", "")
                    methods = m.get("supportedGenerationMethods", [])
                    if "generateContent" in methods and "flash" in name.lower():
                        active_model = name
                        break
                if not active_model:
                    for m in models:
                        if "generateContent" in m.get("supportedGenerationMethods", []):
                            active_model = m.get("name", "")
                            break
                if not active_model:
                    return {"ok": False, "connected": True, "report": "Is API Key par koi active Gemini model nahi mila."}

                url = f"https://generativelanguage.googleapis.com/v1beta/{active_model}:generateContent?key={api_key}"
                r = requests.post(url, json={"contents": [{"parts": [{"text": prompt}]}]}, timeout=25)
                if r.status_code == 200:
                    text = r.json()["candidates"][0]["content"]["parts"][0]["text"]
                    return {
                        "ok": True,
                        "connected": True,
                        "provider": f"Gemini AI ({active_model.replace('models/', '')})",
                        "report": "🔍 Agent ne pakdi kamiyan:\n- " + "\n- ".join(weaknesses) + f"\n\n🛠️ Gemini Sudhar Nirdesh:\n{text}"
                    }
                return {"ok": False, "connected": True, "report": f"Gemini AI Error: HTTP {r.status_code} ({active_model})"}
            except Exception as e:
                return {"ok": False, "connected": True, "report": f"Gemini AI Error: {str(e)[:80]}"}

        # 2. GEMINI CLOUD (Vertex AI)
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
                    timeout=25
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
                    timeout=25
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
        """100% Local AI Agent — Market khud read karta hai, Gemini use nahi hota."""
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

    @staticmethod
    def auto_commit_to_github(file_path: str, new_code: str, commit_msg: str = "AI Agent Auto-Fix") -> dict:
        """Bina manual copy-paste ke seedha GitHub par commit karta hai."""
        token = os.environ.get("GITHUB_TOKEN", "").strip()
        repo = os.environ.get("GITHUB_REPO", "paliwalashish1995/vajratrade-ai").strip()
        if not token:
            return {"ok": False, "msg": "Render par GITHUB_TOKEN set nahi hai."}

        if file_path.endswith(".py"):
            try:
                compile(new_code, file_path, "exec")
            except SyntaxError as e:
                return {"ok": False, "msg": f"Syntax Error mila, commit roka gaya: {e}"}

        url = f"https://api.github.com/repos/{repo}/contents/{file_path}"
        headers = {
            "Authorization": f"token {token}",
            "Accept": "application/vnd.github.v3+json"
        }
        try:
            r_get = requests.get(url, headers=headers, timeout=10)
            sha = r_get.json().get("sha") if r_get.status_code == 200 else None
            encoded = base64.b64encode(new_code.encode("utf-8")).decode("utf-8")
            payload = {"message": commit_msg, "content": encoded, "branch": "main"}
            if sha:
                payload["sha"] = sha
            r_put = requests.put(url, headers=headers, json=payload, timeout=15)
            if r_put.status_code in (200, 201):
                return {"ok": True, "msg": f"Auto-Commit Successful! ({file_path}) — Render deploy shuru."}
            return {"ok": False, "msg": f"GitHub Error {r_put.status_code}: {r_put.text[:100]}"}
        except Exception as e:
            return {"ok": False, "msg": f"Commit Failed: {str(e)[:80]}"}
                              
