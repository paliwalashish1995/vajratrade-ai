import os
import re
import base64
import requests

# ---- Auto-Commit guard rails (in-app "1-Tap Auto-Fix & Commit") ----
# app.py bhi check karta hai, par yahan dobara check = do taale (galat file GitHub par kabhi na jaye)
COMMIT_ALLOWED = {
    "ai_agent.py": "class VajraMultiRoleAgent",
    "app.py": "Flask(",
    "broker_engine.py": "class UniversalBrokerEngine",
    "templates/index.html": "<html",
}
MAX_COMMIT_BYTES = 500_000
_REPO_RE = re.compile(r"^[A-Za-z0-9_.\-]+/[A-Za-z0-9_.\-]+$")
_BRANCH_RE = re.compile(r"^[A-Za-z0-9_.\-/]{1,60}$")
_INVISIBLE = ("​", "‌", "‍", "﻿", "⁠")


class VajraMultiRoleAgent:
    """
    Role 1 (100% Local): Market momentum read.
    Role 2: Technical health audit (Gemini / Vertex / Claude, warna offline report) + guarded Auto-Commit.
    Privacy: kisi bhi AI ko koi Demat, P&L ya user data nahi jata — sirf technical counts.
    """

    # ------------------------------------------------------------ MARKET READ (LOCAL)
    @staticmethod
    def fast_market_signal(ticks: dict, tick_changes: dict, vix: float = 14.0) -> dict:
        best_inst, best_score, best_chg = "NIFTY", -1.0, 0.0
        for inst in ("NIFTY", "BANKNIFTY", "FINNIFTY", "SENSEX"):
            chg = float((tick_changes or {}).get(inst) or 0.0)
            if abs(chg) > best_score:
                best_score, best_inst, best_chg = abs(chg), inst, chg
        direction = "BULLISH (CE)" if best_chg >= 0 else "BEARISH (PE)"
        if float(vix or 14.0) >= 20.0:
            execution_mode = "CAUTIOUS / SMALL SIZE"
        elif best_score >= 0.25:
            execution_mode = "MOMENTUM ACTIVE"
        else:
            execution_mode = "RANGE / SELECTIVE"
        return {"best_index": best_inst, "direction": direction,
                "momentum_pct": round(best_chg, 2), "execution_mode": execution_mode}

    # ------------------------------------------------------------ AUDIT
    @staticmethod
    def _sanitized(meta: dict) -> dict:
        m = meta or {}
        return {
            "app_version": str(m.get("app_version", "--"))[:20],
            "errors": int(m.get("error_count", 0) or 0),
            "warnings": int(m.get("warn_count", 0) or 0),
            "db": str(m.get("db_backend", "Firebase"))[:20],
            "auto_armed": bool(m.get("auto_armed", False)),
            "vix": str(m.get("vix_level", "NORMAL"))[:10],
        }

    @staticmethod
    def _prompt(p: dict) -> str:
        return (
            "You are a concise reliability auditor for a Python Flask web app (Render hosting, Firebase DB, "
            "HTML/JS frontend inside an Android WebView). Do NOT discuss trading, stocks or finance. "
            f"Health data: version={p['app_version']}, db={p['db']}, errors={p['errors']}, "
            f"warnings={p['warnings']}, auto_armed={p['auto_armed']}, vix={p['vix']}. "
            "Reply with exactly 4 short numbered technical health points in Hinglish, no intro."
        )

    @staticmethod
    def _offline_report(provider: str, p: dict, note: str = "") -> dict:
        report = (
            f"Technical Health Audit ({provider} • {p['app_version']}){' — ' + note if note else ''}:\n"
            f"1. Storage & State: {p['db']} active; single-worker (--workers 1) engine ko duplicate hone se bachata hai.\n"
            f"2. Logs: {p['errors']} errors aur {p['warnings']} warnings recorded hain.\n"
            f"3. Feed Guard: VIX {p['vix']}; feed 90s se purana ho to nayi entry ruki rehti hai.\n"
            f"4. Auto-Mode: {'ARMED' if p['auto_armed'] else 'STANDBY'} — commit se pehle poori file aur syntax check zaroori."
        )
        return {"ok": True, "report": report}

    @staticmethod
    def _gemini(prompt: str):
        key = os.environ.get("GEMINI_API_KEY", "").strip()
        if not key:
            return None, "GEMINI_API_KEY set nahi"
        hdr = {"x-goog-api-key": key}  # key header me — URL me daalne se server logs me chhap sakti hai
        try:
            rl = requests.get("https://generativelanguage.googleapis.com/v1beta/models", headers=hdr, timeout=10)
            if rl.status_code != 200:
                return None, f"Gemini model list HTTP {rl.status_code}"
            names = [m.get("name", "") for m in rl.json().get("models", [])
                     if "generateContent" in m.get("supportedGenerationMethods", [])]
            names.sort(key=lambda n: (0 if "flash-lite" in n else 1 if "flash" in n else 2))
            for name in names[:3]:
                r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/{name}:generateContent",
                                  headers=hdr, json={"contents": [{"parts": [{"text": prompt}]}],
                                                     "generationConfig": {"maxOutputTokens": 300}}, timeout=25)
                if r.status_code == 200:
                    cands = (r.json() or {}).get("candidates") or []
                    parts = ((cands[0] if cands else {}).get("content") or {}).get("parts") or []
                    txt = "".join(x.get("text", "") for x in parts if isinstance(x, dict) and not x.get("thought")).strip()
                    if txt:
                        return f"Gemini ({name.replace('models/', '')})", txt
            return None, "Gemini se jawab nahi mila"
        except Exception as e:
            return None, f"Gemini error: {str(e)[:60]}"

    @staticmethod
    def _vertex(prompt: str):
        endpoint = os.environ.get("VERTEX_AI_ENDPOINT", "").strip()
        token = os.environ.get("VERTEX_AI_TOKEN", "").strip()
        if not (endpoint and token):
            return None, "VERTEX_AI_ENDPOINT / VERTEX_AI_TOKEN set nahi"
        try:
            r = requests.post(endpoint, headers={"Authorization": f"Bearer {token}"},
                              json={"contents": [{"role": "user", "parts": [{"text": prompt}]}]}, timeout=25)
            if r.status_code == 200:
                return "Gemini Cloud", r.json()["candidates"][0]["content"]["parts"][0]["text"]
            return None, f"Vertex HTTP {r.status_code}"
        except Exception as e:
            return None, f"Vertex error: {str(e)[:60]}"

    @staticmethod
    def _claude(prompt: str):
        key = os.environ.get("CLAUDE_API_KEY", "").strip()
        if not key:
            return None, "CLAUDE_API_KEY set nahi"
        model = os.environ.get("CLAUDE_MODEL", "claude-haiku-5-5")
        try:
            r = requests.post("https://api.anthropic.com/v1/messages",
                              headers={"x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"},
                              json={"model": model, "max_tokens": 350, "messages": [{"role": "user", "content": prompt}]},
                              timeout=25)
            if r.status_code == 200:
                return "Claude AI", r.json()["content"][0]["text"]
            return None, f"Claude HTTP {r.status_code}"
        except Exception as e:
            return None, f"Claude error: {str(e)[:60]}"

    @staticmethod
    def run_cloud_audit(enabled: bool, provider: str, meta: dict) -> dict:
        if not enabled:
            return {"ok": False, "error": "AI Cloud Auditor OFF hai. Pehle switch ON karein."}
        p = VajraMultiRoleAgent._sanitized(meta)
        prompt = VajraMultiRoleAgent._prompt(p)
        fn = {"gemini_ai": VajraMultiRoleAgent._gemini, "gemini_cloud": VajraMultiRoleAgent._vertex,
              "claude_ai": VajraMultiRoleAgent._claude}.get(provider, VajraMultiRoleAgent._gemini)
        label, text = fn(prompt)
        if label:
            return {"ok": True, "provider": label, "report": f"🛠️ {label} Audit:\n{text}"}
        # Cloud na mile to offline report — app kabhi khali jawab nahi dega
        return VajraMultiRoleAgent._offline_report(provider, p, note=f"offline ({text})")

    # ------------------------------------------------------------ GUARDED AUTO-COMMIT
    @staticmethod
    def auto_commit_to_github(file_path: str, new_code: str, commit_msg: str = "AI Agent Auto-Fix") -> dict:
        if os.environ.get("AUTOCOMMIT_ENABLED", "1").strip().lower() in ("0", "false", "no", "off"):
            return {"ok": False, "msg": "Auto-Commit band hai (AUTOCOMMIT_ENABLED=0)."}
        token = os.environ.get("GITHUB_TOKEN", "").strip()
        repo = os.environ.get("GITHUB_REPO", "paliwalashish1995/vajratrade-ai").strip()
        branch = os.environ.get("GITHUB_BRANCH", "main").strip() or "main"
        if not token:
            return {"ok": False, "msg": "Render par GITHUB_TOKEN set nahi hai."}
        if not _REPO_RE.match(repo) or not _BRANCH_RE.match(branch):
            return {"ok": False, "msg": "GITHUB_REPO ya GITHUB_BRANCH galat format me hai."}

        file_path = str(file_path or "").strip().lstrip("/")
        new_code = str(new_code or "")
        if file_path not in COMMIT_ALLOWED:
            return {"ok": False, "msg": "Ye file commit ke liye allowed nahi hai (sirf app ki 4 files)."}
        if not new_code.strip():
            return {"ok": False, "msg": "Code khali hai, commit roka gaya."}
        if len(new_code.encode("utf-8")) > MAX_COMMIT_BYTES:
            return {"ok": False, "msg": "Code bahut bada hai, commit roka gaya."}
        if COMMIT_ALLOWED[file_path] not in new_code:
            return {"ok": False, "msg": f"Ye {file_path} jaisa code nahi lagta (galat file chuni?). Commit roka gaya."}
        if any(ch in new_code for ch in _INVISIBLE):
            # Mobile copy-paste me chhupe characters (U+200B) aa jate hain — inse deploy toot sakta hai
            for ch in _INVISIBLE:
                new_code = new_code.replace(ch, "")
        if file_path.endswith(".py"):
            try:
                compile(new_code, file_path, "exec")
            except SyntaxError as e:
                return {"ok": False, "msg": f"Syntax Error line {e.lineno}: {e.msg} — commit roka gaya."}

        commit_msg = (str(commit_msg or "AI Agent Auto-Fix").strip() or "AI Agent Auto-Fix")[:100]
        url = f"https://api.github.com/repos/{repo}/contents/{file_path}"
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                   "X-GitHub-Api-Version": "2022-11-28"}
        try:
            r_get = requests.get(url, headers=headers, params={"ref": branch}, timeout=12)
            if r_get.status_code == 200:
                sha = (r_get.json() or {}).get("sha")
            elif r_get.status_code == 404:
                sha = None
            else:
                return {"ok": False, "msg": f"GitHub read failed (HTTP {r_get.status_code})."}
            payload = {"message": commit_msg,
                       "content": base64.b64encode(new_code.encode("utf-8")).decode("ascii"),
                       "branch": branch}
            if sha:
                payload["sha"] = sha
            r_put = requests.put(url, headers=headers, json=payload, timeout=15)
            if r_put.status_code in (200, 201):
                return {"ok": True, "msg": f"{file_path} GitHub ({branch}) par commit ho gaya — Render deploy shuru."}
            return {"ok": False, "msg": f"GitHub commit failed (HTTP {r_put.status_code})."}
        except Exception as e:
            return {"ok": False, "msg": f"Commit error: {str(e)[:90]}"}
