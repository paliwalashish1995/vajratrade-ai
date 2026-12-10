import os
import re
import base64
import requests

# ---- Auto-Commit guard rails (in-app "1-Tap Auto-Fix & Commit") ----
COMMIT_ALLOWED = {
    "ai_agent.py": "def auto_commit_to_github",
    "app.py": "Flask(",
    "broker_engine.py": "class UniversalBrokerEngine",
    "templates/index.html": "<html",
}
MAX_COMMIT_BYTES = 400_000
_REPO_RE = re.compile(r"^[A-Za-z0-9_.\-]+/[A-Za-z0-9_.\-]+$")


class VajraMultiRoleAgent:
    """
    Role 1 (100% Local - No cloud AI): Market Momentum, Smart TSL & PCR/OI Analysis
    Role 2 (Local Defect Finder + Cloud Audit + guarded Auto-Commit to GitHub)
    """

    @staticmethod
    def build_sanitized_audit_payload(runtime_meta: dict) -> dict:
        """STRICT PRIVACY SHIELD: Zero user/Demat/P&L data."""
        return {
            "app_version": runtime_meta.get("app_version", "v2.8.2"),
            "error_log_count": int(runtime_meta.get("error_count", 0)),
            "warn_log_count": int(runtime_meta.get("warn_count", 0)),
            "db_backend": runtime_meta.get("db_backend", "Firebase"),
            "keep_alive_active": bool(runtime_meta.get("keep_alive_active", True)),
            "auto_mode_armed": bool(runtime_meta.get("auto_armed", False)),
            "vix_level": runtime_meta.get("vix_level", "NORMAL"),
        }

    @staticmethod
    def detect_local_weaknesses(p: dict) -> list:
        w = []
        if p["error_log_count"] > 0:
            w.append(f"App mein {p['error_log_count']} runtime errors aaye hain.")
        if p["warn_log_count"] > 2:
            w.append(f"Logs mein {p['warn_log_count']} warnings hain (stability issue).")
        if p["db_backend"] != "Firebase":
            w.append("Cloud Firebase DB active nahi hai, local SQLite chal raha hai.")
        if not p["keep_alive_active"]:
            w.append("24x7 Keep-Alive ping inactive hai.")
        if not w:
            w.append("Abhi koi critical error nahi hai; Flask API speed, WebView UI polish aur Firebase security upgrade suggest karein.")
        return w

    @staticmethod
    def _build_prompt(weaknesses, payload) -> str:
        return (
            "You are a senior Python Flask + Android WebView + Firebase engineer. "
            "APP STACK: Python Flask backend on Render, HTML/JS frontend (templates/index.html) wrapped in Android WebView APK, Firebase DB. "
            "STRICT RULES: 1) Do NOT mention Jetpack Compose, Kotlin, or ProGuard. "
            "2) Do NOT talk about stock market, trading, or finance. "
            "3) Do NOT write any intro or thinking notes. "
            f"Detected Weaknesses: {weaknesses} | Status: {payload}. "
            "Output ONLY 3 numbered, short, direct fix instructions in Hinglish (max 1 line each) specific to Flask, HTML/JS WebView, or Firebase."
        )

    @staticmethod
    def _gemini_studio(prompt, weaknesses) -> dict:
        key = os.environ.get("GEMINI_API_KEY", "").strip()
        if not key:
            return {"ok": False, "connected": False, "report": "Render par GEMINI_API_KEY set nahi hai."}
        hdr = {"x-goog-api-key": key}
        last_err = "Koi active model nahi mila"
        try:
            for ver in ("v1beta", "v1"):
                rl = requests.get(f"https://generativelanguage.googleapis.com/{ver}/models", headers=hdr, timeout=15)
                if rl.status_code != 200:
                    last_err = f"List HTTP {rl.status_code} ({ver})"
                    continue
                valid = [m.get("name", "") for m in rl.json().get("models", [])
                         if "generateContent" in m.get("supportedGenerationMethods", [])]
                valid.sort(key=lambda n: (0 if "flash-lite" in n.lower() else
                                          1 if "2.0-flash" in n.lower() else
                                          2 if "1.5-flash" in n.lower() else
                                          3 if "flash" in n.lower() else 4))
                for name in valid[:4]:
                    url = f"https://generativelanguage.googleapis.com/{ver}/{name}:generateContent"
                    body = {"contents": [{"parts": [{"text": prompt}]}],
                            "generationConfig": {"maxOutputTokens": 250}}
                    try:
                        r = requests.post(url, headers=hdr, json=body, timeout=45)
                    except requests.Timeout:
                        last_err = f"Timeout ({name})"
                        continue
                    if r.status_code == 200:
                        parts = r.json()["candidates"][0]["content"]["parts"]
                        text = "\n".join(p.get("text", "") for p in parts if not p.get("thought")).strip() \
                            or parts[-1].get("text", "").strip()
                        return {"ok": True, "connected": True,
                                "provider": f"Gemini AI ({name.replace('models/', '')})",
                                "report": "🔍 Agent ne pakdi kamiyan:\n- " + "\n- ".join(weaknesses)
                                          + f"\n\n🛠️ Gemini Sudhar Nirdesh:\n{text}"}
                    last_err = f"HTTP {r.status_code} ({ver}/{name})"
            return {"ok": False, "connected": True, "report": f"Gemini AI Error: {last_err}"}
        except Exception as e:
            return {"ok": False, "connected": True, "report": f"Gemini AI Error: {str(e)[:80]}"}

    @staticmethod
    def _vertex(prompt) -> dict:
        endpoint = os.environ.get("VERTEX_AI_ENDPOINT", "").strip()
        token = os.environ.get("VERTEX_AI_TOKEN", "").strip()
        if not (endpoint and token):
            return {"ok": False, "connected": False,
                    "report": "Render par VERTEX_AI_ENDPOINT aur VERTEX_AI_TOKEN set nahi hai."}
        try:
            r = requests.post(endpoint,
                              headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                              json={"contents": [{"role": "user", "parts": [{"text": prompt}]}]}, timeout=45)
            if r.status_code == 200:
                text = r.json()["candidates"][0]["content"]["parts"][0]["text"]
                return {"ok": True, "connected": True, "provider": "Gemini Cloud", "report": text}
            return {"ok": False, "connected": True, "report": f"Gemini Cloud Error: HTTP {r.status_code}"}
        except Exception as e:
            return {"ok": False, "connected": True, "report": f"Gemini Cloud Error: {str(e)[:80]}"}

    @staticmethod
    def _claude(prompt) -> dict:
        key = os.environ.get("CLAUDE_API_KEY", "").strip()
        if not key:
            return {"ok": False, "connected": False, "report": "Render par CLAUDE_API_KEY set nahi hai."}
        model = os.environ.get("CLAUDE_MODEL", "claude-haiku-5-5")
        try:
            r = requests.post("https://api.anthropic.com/v1/messages",
                              headers={"x-api-key": key, "anthropic-version": "2023-06-01",
                                       "content-type": "application/json"},
                              json={"model": model, "max_tokens": 350,
                                    "messages": [{"role": "user", "content": prompt}]}, timeout=45)
            if r.status_code == 200:
                return {"ok": True, "connected": True, "provider": "Claude AI",
                        "report": r.json()["content"][0]["text"]}
            return {"ok": False, "connected": True, "report": f"Claude AI Error: HTTP {r.status_code}"}
        except Exception as e:
            return {"ok": False, "connected": True, "report": f"Claude AI Error: {str(e)[:80]}"}

    @staticmethod
    def run_cloud_audit(enabled: bool, provider: str, runtime_meta: dict) -> dict:
        if not enabled:
            return {"ok": False, "connected": False,
                    "report": "AI Cloud Agent abhi DISCONNECTED hai. Audit ke liye switch ON karein."}
        payload = VajraMultiRoleAgent.build_sanitized_audit_payload(runtime_meta)
        weaknesses = VajraMultiRoleAgent.detect_local_weaknesses(payload)
        prompt = VajraMultiRoleAgent._build_prompt(weaknesses, payload)
        if provider == "gemini_ai":
            return VajraMultiRoleAgent._gemini_studio(prompt, weaknesses)
        if provider == "gemini_cloud":
            return VajraMultiRoleAgent._vertex(prompt)
        if provider == "claude_ai":
            return VajraMultiRoleAgent._claude(prompt)
        return {"ok": False, "connected": False, "report": "Invalid AI Provider selected."}

    @staticmethod
    def fast_market_signal(ticks: dict, tick_changes: dict, vix: float) -> dict:
        """100% local momentum read."""
        best_inst, best_chg = "NIFTY", 0.0
        for inst in ("NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX"):
            chg = float(tick_changes.get(inst, 0.0))
            if abs(chg) > abs(best_chg):
                best_inst, best_chg = inst, chg
        direction = "CE" if best_chg >= 0 else "PE"
        mode = "FAST_SCALP" if (vix < 18.0 and abs(best_chg) >= 0.20) else "CAUTIOUS"
        return {"best_index": best_inst, "direction": direction,
                "momentum_pct": best_chg, "execution_mode": mode}

    @staticmethod
    def calculate_trailing_sl(entry_price: float, current_price: float, current_sl: float,
                              trail_pct: float = 0.5) -> dict:
        if current_price <= entry_price:
            return {"new_sl": current_sl, "updated": False}
        candidate = round(current_price * (1.0 - trail_pct / 100.0), 2)
        if candidate > current_sl:
            return {"new_sl": candidate, "updated": True}
        return {"new_sl": current_sl, "updated": False}

    @staticmethod
    def analyze_pcr_oi(call_oi: float, put_oi: float) -> dict:
        if call_oi <= 0:
            return {"pcr": 1.0, "sentiment": "NEUTRAL"}
        pcr = round(put_oi / call_oi, 2)
        sentiment = "BULLISH" if pcr >= 1.25 else ("BEARISH" if pcr <= 0.75 else "SIDEWAYS")
        return {"pcr": pcr, "sentiment": sentiment}

    @staticmethod
    def auto_commit_to_github(file_path: str, new_code: str, commit_msg: str = "AI Agent Auto-Fix") -> dict:
        """Guarded commit. Off-switch: Render env AUTOCOMMIT_ENABLED=0."""
        if os.environ.get("AUTOCOMMIT_ENABLED", "1").strip() == "0":
            return {"ok": False, "msg": "Auto-Commit band hai (AUTOCOMMIT_ENABLED=0)."}
        token = os.environ.get("GITHUB_TOKEN", "").strip()
        repo = os.environ.get("GITHUB_REPO", "paliwalashish1995/vajratrade-ai").strip()
        if not token:
            return {"ok": False, "msg": "Render par GITHUB_TOKEN set nahi hai."}
        if not _REPO_RE.match(repo):
            return {"ok": False, "msg": "GITHUB_REPO galat format me hai."}

        file_path = str(file_path or "").strip().lstrip("/")
        new_code = str(new_code or "")
        if file_path not in COMMIT_ALLOWED:
            return {"ok": False, "msg": "Ye file commit ke liye allowed nahi hai."}
        if not new_code.strip():
            return {"ok": False, "msg": "Code khali hai, commit roka gaya."}
        if len(new_code.encode("utf-8")) > MAX_COMMIT_BYTES:
            return {"ok": False, "msg": "Code bahut bada hai, commit roka gaya."}
        if COMMIT_ALLOWED[file_path] not in new_code:
            return {"ok": False,
                    "msg": f"Ye {file_path} jaisa code nahi lagta (galat file select?). Commit roka gaya."}
        if file_path.endswith(".py"):
            try:
                compile(new_code, file_path, "exec")
            except SyntaxError as e:
                return {"ok": False, "msg": f"Syntax Error mila, commit roka gaya: {e}"}

        commit_msg = (str(commit_msg or "AI Agent Auto-Fix").strip() or "AI Agent Auto-Fix")[:100]
        url = f"https://api.github.com/repos/{repo}/contents/{file_path}"
        headers = {"Authorization": f"Bearer {token}",
                   "Accept": "application/vnd.github+json",
                   "X-GitHub-Api-Version": "2022-11-28"}
        try:
            r_get = requests.get(url, headers=headers, params={"ref": "main"}, timeout=10)
            if r_get.status_code == 200:
                sha = r_get.json().get("sha")
            elif r_get.status_code == 404:
                sha = None
            else:
                return {"ok": False, "msg": f"GitHub Error {r_get.status_code}: {r_get.text[:100]}"}
            payload = {"message": commit_msg,
                       "content": base64.b64encode(new_code.encode("utf-8")).decode("utf-8"),
                       "branch": "main"}
            if sha:
                payload["sha"] = sha
            r_put = requests.put(url, headers=headers, json=payload, timeout=15)
            if r_put.status_code in (200, 201):
                return {"ok": True, "msg": f"Auto-Commit Successful! ({file_path}) — Render deploy shuru."}
            return {"ok": False, "msg": f"GitHub Error {r_put.status_code}: {r_put.text[:100]}"}
        except Exception as e:
            return {"ok": False, "msg": f"Commit Failed: {str(e)[:80]}"}
