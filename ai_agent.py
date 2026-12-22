import os
import time
import json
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
_INVISIBLE = ("\u200b", "\u200c", "\u200d", "\ufeff", "\u2060")  # escape likha hai taaki copy-paste me na mite


_BUG_SCHEMA = {
    "type": "OBJECT",
    "properties": {
        "bugs": {
            "type": "ARRAY",
            "items": {
                "type": "OBJECT",
                "properties": {
                    "id": {"type": "STRING"},
                    "galat_line": {"type": "STRING"},
                    "kaaran": {"type": "STRING"},
                    "fix": {"type": "STRING"},
                    "code": {"type": "STRING"},
                },
                "required": ["id", "kaaran", "fix"],
            },
        },
        "note": {"type": "STRING"},
    },
    "required": ["bugs"],
}


def _degenerate(txt: str) -> bool:
    """Ek chhota tukda 25+ baar lagatar dohraya ho (jaise ':) :) :)'), ya ek hi line baar-baar."""
    t = str(txt or "")
    if re.search(r"(\S{1,12})(?:\s+\1){24,}", t):
        return True
    words = t.split()
    if len(words) > 200:
        top = max(words.count(w) for w in set(words[:400]))
        if top > len(words) * 0.3:
            return True
    return False


# Sirf yahi checks code ki galti ho sakte hain; baaki settings/config hain (unka hal local hint me hai)
CODE_CHECK_IDS = {"engine_owner", "bg_threads", "engine_loop", "feed_age", "feed_restarts", "price_frozen",
                  "sensex_feed", "analyst", "db", "encryption"}


def _bugs_to_text(raw: str) -> str:
    """Gemini ka JSON jawab -> '### id / Kaaran / Fix / code' wala report (app isi se Copy button banata hai)."""
    try:
        data = json.loads(raw)
    except ValueError:
        return raw
    bugs = data.get("bugs") if isinstance(data, dict) else None
    if not isinstance(bugs, list):
        return raw
    if not bugs:
        return "✅ Koi asli galti nahi mili." + (f"\n{data.get('note')}" if data.get("note") else "")
    out = []
    for i, b in enumerate(bugs[:5], 1):
        if not isinstance(b, dict):
            continue
        out.append(f"### {i}. {str(b.get('id', 'bug'))[:60]}")
        if b.get("galat_line"):
            out.append(f"Galat line: {str(b['galat_line'])[:300]}")
        out.append(f"Kaaran: {str(b.get('kaaran', ''))[:600]}")
        out.append(f"Fix: {str(b.get('fix', ''))[:400]}")
        code = str(b.get("code") or "").strip()
        if code:
            out.append("```python\n" + code[:6000] + "\n```")
        out.append("")
    if data.get("note"):
        out.append(str(data["note"])[:300])
    out.append("Pehle PAPER mode me test karein.")
    return "\n".join(out)


_GEMINI_MODELS = {"names": None, "at": 0.0}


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
        checks = []
        for c in (m.get("checks") or [])[:40]:
            if isinstance(c, dict):
                checks.append({k: str(c.get(k, ""))[:220] for k in ("id", "area", "status", "detail", "hint")})
        return {
            "app_version": str(m.get("app_version", "--"))[:20],
            "errors": int(m.get("error_count", 0) or 0),
            "warnings": int(m.get("warn_count", 0) or 0),
            "db": str(m.get("db_backend", "Firebase"))[:20],
            "auto_armed": bool(m.get("auto_armed", False)),
            "vix": str(m.get("vix_level", "NORMAL"))[:10],
            "checks": checks,
            "code": str(m.get("code_context", ""))[:8000],
        }

    @staticmethod
    def _prompt(p: dict) -> str:
        bad = [c for c in p["checks"] if c["status"] != "OK"]
        lines = "\n".join(f"- [{c['status']}] {c['area']} / {c['id']}: {c['detail']}" for c in bad) or "- (koi kami nahi)"
        return (
            "You are a senior Python Flask + JavaScript engineer auditing a mobile web app "
            "(Flask on Render with gunicorn, Firebase DB, HTML/JS UI inside an Android WebView APK). "
            "Do NOT give trading or investment advice. Reply in Hinglish.\n\n"
            f"App version: {p['app_version']}\nHealth check results (only problems):\n{lines}\n\n"
            "Relevant current source code:\n```python\n" + (p["code"] or "# (code nahi bheja gaya)") + "\n```\n\n"
            "For EACH problem write exactly this format:\n"
            "### <check id>\n"
            "Kaaran: <1-2 lines, real root cause>\n"
            "Fix: <1-2 lines what to change>\n"
            "```python\n<complete replacement function or small code block that can be copy-pasted; only if code change is needed>\n```\n"
            "Rules: settings/env problems need no code (just say what to set). Never put API keys or secrets in code. "
            "Keep each code block small, correct and complete. At the end add one line: 'Pehle PAPER mode me test karein.'"
        )

    @staticmethod
    def _deep_prompt(p: dict) -> str:
        oks = "\n".join(f"- {c['area']} / {c['id']}: {c['detail']}" for c in p["checks"][:30])
        return (
            "You are a senior Python engineer reviewing the core of an Indian index-options auto-trading Flask app "
            "(PAPER and LIVE modes, NSE hours 09:15-15:30 IST Mon-Fri, prices from Yahoo/NSE). "
            "All automatic health checks passed, so look for HIDDEN LOGIC BUGS in the code below: trades on stale or "
            "frozen prices, trading outside market hours, wrong P&L math, race conditions, missing stop-loss/exit, "
            "double orders, exceptions that silently stop the loop. Do NOT give trading or investment advice. "
            "Reply in Hinglish.\n\n"
            f"App version: {p['app_version']}\nHealth checks (all OK):\n{oks}\n\n"
            "Source code:\n```python\n" + p["code"] + "\n```\n\n"
            "List at most 3 REAL bugs, most serious first (no guesses, no style nits). Before calling something a bug, "
            "re-read the WHOLE function including every if/else branch; a bug must be visible in the given code. "
            "Keep each explanation short. For EACH write exactly:\n"
            "### <short-bug-id>\n"
            "Galat line: `<exact line copied from the code>`\n"
            "Kaaran: <1-2 lines, which line/logic is wrong>\n"
            "Fix: <1-2 lines>\n"
            "```python\n<complete replacement function or small block>\n```\n"
            "If you find no real bug, reply only: 'Koi asli galti nahi mili.' "
            "Never put API keys or secrets in code. End with: 'Pehle PAPER mode me test karein.'"
        )

    @staticmethod
    def _offline_report(provider: str, p: dict, note: str = "") -> dict:
        bad = [c for c in p["checks"] if c["status"] != "OK"]
        if not p["checks"]:
            body = (f"1. Storage: {p['db']}\n2. Logs: {p['errors']} errors, {p['warnings']} warnings\n"
                    f"3. VIX: {p['vix']}\n4. Auto-Mode: {'ARMED' if p['auto_armed'] else 'STANDBY'}")
        elif not bad:
            body = "✅ Saare checks theek hain — koi kami nahi mili."
        else:
            body = "\n".join(f"### {c['id']}\n{'❌' if c['status'] == 'FAIL' else '⚠️'} {c['detail']}\nHal: {c['hint'] or '--'}" for c in bad)
        head = f"Local Agent Report ({p['app_version']}){' — ' + note if note else ''}:\n"
        return {"ok": True, "provider": "Local Agent", "report": head + body}

    @staticmethod
    def _gemini(prompt: str, structured: bool = False, schema: dict = None, max_tokens: int = None):
        key = os.environ.get("GEMINI_API_KEY", "").strip()
        if not key:
            return None, "GEMINI_API_KEY set nahi"
        hdr = {"x-goog-api-key": key}  # key header me — URL me daalne se server logs me chhap sakti hai
        try:
            # Model ki list 1 ghante yaad — har sawaal par alag call nahi (jawab tez, quota kam)
            cached = _GEMINI_MODELS.get("names") if time.time() - _GEMINI_MODELS.get("at", 0) < 3600 else None
            if cached:
                names = list(cached)
            else:
                rl = requests.get("https://generativelanguage.googleapis.com/v1beta/models", headers=hdr, timeout=10)
                if rl.status_code != 200:
                    return None, f"Gemini model list HTTP {rl.status_code}" + (" (key galat/band?)" if rl.status_code in (400, 401, 403) else "")
                names = [m.get("name", "") for m in rl.json().get("models", [])
                         if "generateContent" in m.get("supportedGenerationMethods", [])
                         and "gemini" in m.get("name", "")
                         and not any(x in m.get("name", "") for x in ("tts", "image", "audio", "embedding", "live"))]
            # Code ke liye 'flash' (lite nahi) behtar; 'latest' alias sabse pehle
            names.sort(key=lambda n: (0 if ("flash" in n and "lite" not in n and "latest" in n) else
                                      1 if ("flash" in n and "lite" not in n) else
                                      2 if "flash" in n else 3))
            if names and not cached:
                _GEMINI_MODELS.update(names=list(names), at=time.time())
            last = "Gemini se jawab nahi mila"
            for name in names[:4]:
                gen = {"maxOutputTokens": max_tokens or (4096 if (structured or schema) else 8192), "temperature": 0.4, "topP": 0.9}
                if structured or schema:
                    # JSON form me jawab: model "WAIT... look..." jaisi soch output me nahi likh pata
                    gen.update(responseMimeType="application/json", responseSchema=schema or _BUG_SCHEMA)
                r = None
                for attempt in range(2):
                    # 503 (Gemini server bhara) / 429 (jaldi-jaldi) / 500 / connection toota — thoda ruk kar ek baar dobara, phir agla model
                    try:
                        r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/{name}:generateContent",
                                          headers=hdr, json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": gen},
                                          timeout=75)
                    except requests.RequestException as ce:
                        r = None
                        last = f"Gemini se connection nahi bana ({type(ce).__name__}) — internet/Google server, 1-2 min baad dobara"
                        if attempt == 0:
                            time.sleep(3)
                            continue
                        break
                    if r.status_code in (429, 500, 503) and attempt == 0:
                        time.sleep(4)
                        continue
                    break
                if r is None:
                    continue
                if r.status_code == 400 and (structured or schema):
                    # Kuch purane model JSON schema nahi samajhte — saade text me dobara poochho
                    gen.pop("responseMimeType", None)
                    gen.pop("responseSchema", None)
                    r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/{name}:generateContent",
                                      headers=hdr, json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": gen},
                                      timeout=75)
                if r.status_code == 200:
                    cands = (r.json() or {}).get("candidates") or []
                    parts = ((cands[0] if cands else {}).get("content") or {}).get("parts") or []
                    txt = "".join(x.get("text", "") for x in parts if isinstance(x, dict) and not x.get("thought")).strip()
                    if txt and _degenerate(txt):
                        # Model kabhi ek hi shabd/":)" baar-baar dohrata hai — aisa kachra user ko nahi dikhana
                        last = f"Gemini ne bekaar (dohraya hua) jawab diya ({name.replace('models/', '')})"
                        continue
                    if txt and "responseSchema" in gen:
                        try:
                            json.loads(txt)
                        except ValueError:
                            last = f"Gemini ka JSON adhoora/toota ({name.replace('models/', '')})"
                            continue
                    if txt and "responseSchema" in gen and not schema:
                        txt = _bugs_to_text(txt)
                    if txt and str((cands[0] if cands else {}).get("finishReason", "")).upper() == "MAX_TOKENS":
                        # "Soch" (thinking) me token khatam hone par jawab beech me kat jata hai — user ko saaf batao
                        txt += "\n\n⚠️ Gemini ka jawab lambai ki seema par kat gaya (adhoora). Dobara Run App Audit karein."
                    if txt:
                        return f"Gemini ({name.replace('models/', '')})", txt
                last = f"Gemini HTTP {r.status_code} ({name.replace('models/', '')})" + (
                    " — Gemini ka server abhi bhara hai, 1-2 min baad dobara dabayein" if r.status_code == 503 else
                    " — bahut jaldi-jaldi maanga, 1 min baad" if r.status_code == 429 else "")
            return None, last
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
                              json={"contents": [{"role": "user", "parts": [{"text": prompt}]}],
                                    "generationConfig": {"maxOutputTokens": 3000, "temperature": 0.2}}, timeout=60)
            if r.status_code == 200:
                return "Gemini Cloud", r.json()["candidates"][0]["content"]["parts"][0]["text"]
            return None, f"Vertex HTTP {r.status_code}"
        except Exception as e:
            return None, f"Vertex error: {str(e)[:60]}"

    @staticmethod
    def _claude(prompt: str):
        key = os.environ.get("CLAUDE_API_KEY", "").strip() or os.environ.get("ANTHROPIC_API_KEY", "").strip()
        if not key:
            return None, "CLAUDE_API_KEY set nahi"
        model = os.environ.get("CLAUDE_MODEL", "claude-haiku-5-5").strip()
        try:
            r = requests.post("https://api.anthropic.com/v1/messages",
                              headers={"x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"},
                              json={"model": model, "max_tokens": 3000, "temperature": 0.2,
                                    "messages": [{"role": "user", "content": prompt}]},
                              timeout=60)
            if r.status_code == 200:
                parts = (r.json() or {}).get("content") or []
                txt = "".join(x.get("text", "") for x in parts if isinstance(x, dict) and x.get("type") == "text").strip()
                if txt:
                    return f"Claude ({model})", txt
                return None, "Claude ne khali jawab diya"
            if r.status_code == 401:
                return None, "Claude key galat hai (HTTP 401)"
            if r.status_code in (402, 403):
                return None, "Claude account me credit/permission nahi (Console > Billing check karein)"
            if r.status_code == 404:
                return None, f"Claude model '{model}' nahi mila — CLAUDE_MODEL env badlein"
            return None, f"Claude HTTP {r.status_code}"
        except Exception as e:
            return None, f"Claude error: {str(e)[:60]}"

    @staticmethod
    def run_cloud_audit(enabled: bool, provider: str, meta: dict) -> dict:
        p = VajraMultiRoleAgent._sanitized(meta)
        if not enabled:
            return VajraMultiRoleAgent._offline_report(provider, p, note="AI OFF — sirf local jaanch")
        bad = [c for c in p["checks"] if c["status"] != "OK" and c.get("id") in CODE_CHECK_IDS]
        cfg = [c for c in p["checks"] if c["status"] != "OK" and c.get("id") not in CODE_CHECK_IDS]
        cfg_txt = ("⚙️ Settings ki chetavni (code ki galti nahi):\n" + "\n".join(f"• {c['detail']} → {c['hint'] or '--'}" for c in cfg) + "\n\n") if cfg else ""
        p = dict(p, checks=[c for c in p["checks"] if c.get("id") in CODE_CHECK_IDS or c["status"] == "OK"])
        deep = bool(p["checks"]) and not bad
        if deep and not p["code"]:
            r0 = VajraMultiRoleAgent._offline_report(provider, p, note="AI call ki zarurat nahi")
            r0["report"] = cfg_txt + r0["report"]
            return r0
        # Sab check ✅ hon tab bhi AI asli engine code padh kar chhupi (logic) galtiyan dhoondhta hai
        prompt = VajraMultiRoleAgent._deep_prompt(p) if deep else VajraMultiRoleAgent._prompt(p)
        fn = {"gemini_ai": VajraMultiRoleAgent._gemini, "gemini_cloud": VajraMultiRoleAgent._vertex,
              "claude_ai": VajraMultiRoleAgent._claude}.get(provider, VajraMultiRoleAgent._gemini)
        label, text = fn(prompt, structured=True) if fn is VajraMultiRoleAgent._gemini else fn(prompt)
        if label:
            return {"ok": True, "provider": label,
                    "report": f"{cfg_txt}🛠️ {label} — {'code ki gehri jaanch' if deep else 'kamiyan aur fix-code'}:\n\n{text}\n\n⚠️ AI ka code lagane se pehle dhyan se padhein; galat ho sakta hai."}
        # Cloud na mile to local report — har kami ka hal phir bhi milega
        rep_ = VajraMultiRoleAgent._offline_report(provider, p, note=f"AI nahi mila ({text})")
        rep_["report"] = cfg_txt + rep_["report"]
        return rep_

    # ------------------------------------------------------------ SUPER ANALYST: MARKET VIEW
    @staticmethod
    def _parse_json(txt):
        try:
            return json.loads(txt)
        except (ValueError, TypeError):
            m = re.search(r"\{.*\}", str(txt or ""), re.S)
            if m:
                try:
                    return json.loads(m.group(0))
                except ValueError:
                    return None
        return None

    @staticmethod
    def market_view(ctx: dict) -> dict:
        """Analyst ke asli data ka saaf Hinglish saar. Sirf data ka matlab — koi pakki salah/guarantee nahi."""
        snap = ctx.get("analyst") or {}
        lines = []
        for sym, d in (snap.get("idx") or {}).items():
            if not d:
                continue
            dec = d.get("decision") or {}
            t = d.get("tech") or {}
            lines.append(f"{sym}: spot {d.get('spot')}, PCR {d.get('pcr')}, MaxPain {d.get('max_pain')}, Support {d.get('support')}, "
                         f"Resistance {d.get('resistance')}, CE OI chg {d.get('ce_oi_chg')}, PE OI chg {d.get('pe_oi_chg')}, ATM IV {d.get('atm_iv')}, "
                         f"EMA9 {t.get('ema9')}, EMA21 {t.get('ema21')}, RSI {t.get('rsi')}, app-score {dec.get('score')} ({dec.get('dir')})")
        fii = snap.get("fii") or {}
        board = ", ".join(f"{b['id']} {b['w']}/{b['n']}" for b in (snap.get("scoreboard") or []) if b.get("n"))
        prompt = (
            "You are an Indian index-options market data analyst. Explain what the DATA below shows, in simple Hinglish "
            "(Hindi in Roman script). Do not give guaranteed predictions or personal investment advice; describe bias, key levels and risks. "
            "Be concise. Do not think aloud.\n\n"
            f"Index data:\n" + "\n".join(lines) + "\n"
            f"FII net: {fii.get('fii')} cr, DII net: {fii.get('dii')} cr ({fii.get('date')})\n"
            f"India VIX: {ctx.get('vix')}, GIFT NIFTY: {ctx.get('gift')}\n"
            f"Day change %: {ctx.get('chg')}\nNews: {ctx.get('news')}\n"
            f"Signal scoreboard (wins/total, 15-min): {board or 'abhi data kam'}\n"
        )
        schema = {"type": "OBJECT", "properties": {
            "bias": {"type": "STRING"}, "summary": {"type": "STRING"},
            "levels": {"type": "ARRAY", "items": {"type": "STRING"}},
            "bull_points": {"type": "ARRAY", "items": {"type": "STRING"}},
            "bear_points": {"type": "ARRAY", "items": {"type": "STRING"}},
            "risk": {"type": "STRING"}}, "required": ["bias", "summary"]}
        label, txt = VajraMultiRoleAgent._gemini(prompt, schema=schema) if lines else (None, "Analyst data abhi nahi")
        data = VajraMultiRoleAgent._parse_json(txt) if label else None
        if not data:
            # Local saar — AI na ho tab bhi asli data dikhe
            out = ["🧠 Local Analyst (AI nahi mila: " + str(txt)[:80] + ")"]
            for sym, d in (snap.get("idx") or {}).items():
                dec = (d or {}).get("decision") or {}
                if d:
                    out.append(f"• {sym}: {dec.get('dir', 'WAIT')} {dec.get('conf', 0)}% — {dec.get('why', '')} | S {d.get('support')} / R {d.get('resistance')} | Max Pain {d.get('max_pain')}")
            out.append("\n(Ye data ka saar hai, investment advice nahi.)")
            return {"ok": True, "report": "\n".join(out)}
        rep_lines = [f"🧠 {label} — Market View", f"Bias: {data.get('bias', '--')}", str(data.get("summary", ""))]
        if data.get("levels"):
            rep_lines.append("📍 Levels: " + " | ".join(map(str, data["levels"][:6])))
        if data.get("bull_points"):
            rep_lines.append("🟢 Tezi ke paksh me:\n- " + "\n- ".join(map(str, data["bull_points"][:4])))
        if data.get("bear_points"):
            rep_lines.append("🔴 Mandi ke paksh me:\n- " + "\n- ".join(map(str, data["bear_points"][:4])))
        if data.get("risk"):
            rep_lines.append("⚠️ Jokhim: " + str(data["risk"]))
        rep_lines.append("\n(AI ka data-saar hai, investment advice nahi. Faisla khud karein.)")
        return {"ok": True, "report": "\n\n".join(rep_lines)}

    # ------------------------------------------------------------ FEATURE ADVISOR
    @staticmethod
    def feature_advisor(ctx: dict) -> dict:
        """App me kaunse naye fetcher/suvidha judne chahiye — sirf sujhav, khud code commit nahi karta."""
        prompt = (
            "You are a product engineer for an Indian retail index-options auto-trading app (NSE/BSE, Kotak Neo API, Flask, Render free tier). "
            "Given the CURRENT features and signal scoreboard, suggest up to 6 NEW data fetchers or features that would most improve "
            "trade decisions or safety. Only use legal, public or broker-API data sources (no scraping of paid/private services, no login bypass). "
            "Prefer things feasible on a free server. Reply in short Hinglish. Do not think aloud.\n\n"
            "Current features:\n- " + "\n- ".join(ctx.get("features") or []) +
            f"\n\nSignal scoreboard: {ctx.get('scoreboard')}\nAnalyst status: {ctx.get('analyst_msg')}\nVersion: {ctx.get('version')}\n"
        )
        schema = {"type": "OBJECT", "properties": {"ideas": {"type": "ARRAY", "items": {"type": "OBJECT", "properties": {
            "title": {"type": "STRING"}, "why": {"type": "STRING"}, "data_source": {"type": "STRING"},
            "effort": {"type": "STRING", "enum": ["LOW", "MEDIUM", "HIGH"]}}, "required": ["title", "why"]}}}, "required": ["ideas"]}
        label, txt = VajraMultiRoleAgent._gemini(prompt, schema=schema)
        data = VajraMultiRoleAgent._parse_json(txt) if label else None
        if not data or not data.get("ideas"):
            return {"ok": True, "report": "💡 Feature Advisor (AI nahi mila: " + str(txt)[:80] + ")\n\nLocal sujhav:\n"
                    "• Futures OI build-up (long/short build-up) — NSE derivatives data\n"
                    "• Expiry-day alag niyam (theta tez) — expiry ke din chhota target\n"
                    "• Telegram par har trade ka alert — pehle se OTP bot hai\n"
                    "• Signal Scoreboard ke hisaab se kamzor signal apne aap band"}
        out = [f"💡 {label} — Naye fetcher/suvidha ke sujhav:"]
        for i, it in enumerate(data["ideas"][:6], 1):
            out.append(f"\n{i}. {it.get('title', '')}  [{it.get('effort', '?')}]\n   Kyon: {it.get('why', '')}"
                       + (f"\n   Data: {it.get('data_source')}" if it.get("data_source") else ""))
        out.append("\n\nJo pasand aaye: AI Tools → 🛠️ Code Builder me us sujhav ka naam likhein → poori file ban jayegi (PIN se commit).")
        return {"ok": True, "report": "\n".join(out), "ideas": [{"title": it.get("title", ""), "why": it.get("why", "")} for it in data["ideas"][:6]]}

    # ------------------------------------------------------------ CODE BUILDER (sujhav -> badlav)
    @staticmethod
    @staticmethod
    def pick_files(task: str, files: dict) -> dict:
        """🛠️ Kaam ke liye kaun-kaun si file badalni padegi — AI tay kare (ek ya zyada). files = {path: kaam ka varnan}.
        AI na mile to shabd dekh kar (UI → index.html, logic → app.py, Kotak → broker_engine.py, dono ho to dono)."""
        t = task.lower()
        kw = {
            "templates/index.html": ("button", "tab", "screen", "card", "dikh", "rang", "color", "ui", "page", "design", "box", "dabba", "switch", "font", "bada", "chhota"),
            "app.py": ("niyam", "rule", "trade", "sl", "target", "loss", "profit", "agent", "engine", "setting", "entry", "exit", "lot", "strike", "api"),
            "broker_engine.py": ("kotak", "broker", "order", "fund", "demat", "login"),
            "ai_agent.py": ("gemini", "ai ", "prompt", "audit", "code builder"),
        }
        guess = sorted([f for f, ws in kw.items() if f in files and any(w in t for w in ws)], key=list(files).index) or ["app.py"]
        lst = "\n".join(f"- {f}: {d}" for f, d in files.items())
        prompt = ("Owner of a Flask trading app asks for a change (Hinglish). Decide which files must change. Files:\n" + lst +
                  f"\n\nTask: {task}\n\nReturn JSON: files (only from the list, 1-3, most important first; UI-only change = only templates/index.html; "
                  "new setting/switch shown on screen = app.py AND templates/index.html), why (Hinglish, 1 line). Do not think aloud.")
        schema = {"type": "OBJECT", "properties": {"files": {"type": "ARRAY", "items": {"type": "STRING"}}, "why": {"type": "STRING"}}, "required": ["files"]}
        label, txt = VajraMultiRoleAgent._gemini(prompt, schema=schema, max_tokens=1024)
        data = VajraMultiRoleAgent._parse_json(txt) if label else None
        got = [f for f in ((data or {}).get("files") or []) if f in files]
        if got:
            order = list(files)
            return {"files": sorted(dict.fromkeys(got[:3]), key=order.index), "why": str((data or {}).get("why", ""))[:200], "by": "AI"}
        return {"files": guess[:3], "why": "AI ne file nahi batayi — shabd dekh kar chuna", "by": "shabd"}

    @staticmethod
    def build_patch(task: str, file_path: str, code: str, others=None) -> dict:
        """AI se poori file nahi likhwate (lambi file me AI galti/katna karta hai). AI sirf chhote
        'dhoondo -> badlo' tukde deta hai; server unhe asli file par lagakar POORI file banata aur jaanchta hai."""
        multi = ("This change spans several files: " + ", ".join(others) + f". In THIS file ({file_path}) make only the part that belongs here; "
                 "keep names (setting keys, element ids, API routes) consistent across files.\n") if others else ""
        prompt = (
            "You are a careful senior engineer editing ONE file of a Flask auto-trading app (Indian index options, Kotak Neo, PAPER/LIVE). "
            f"File: {file_path}. Task (Hinglish, from the owner): {task}\n{multi}\n"
            "Return minimal edits as JSON. Each edit: 'find' = an EXACT substring copied from the file (5-25 lines, must occur exactly once), "
            "'replace' = the new text for that part (keep indentation/style). Keep all existing features and safety guards working. "
            "Never add API keys/secrets, never weaken PIN/LIVE checks, never auto-enable LIVE. Prefer small, safe changes. "
            "Also give: summary (Hinglish, 1-2 lines), benefits (Hinglish bullets), risks (Hinglish), test_steps (Hinglish, how to check in PAPER). "
            "If the task is unsafe or not possible in this file, return no edits and explain in summary. Do not think aloud.\n\n"
            "----- FILE START -----\n" + code + "\n----- FILE END -----"
        )
        schema = {"type": "OBJECT", "properties": {
            "summary": {"type": "STRING"},
            "benefits": {"type": "ARRAY", "items": {"type": "STRING"}},
            "risks": {"type": "ARRAY", "items": {"type": "STRING"}},
            "test_steps": {"type": "ARRAY", "items": {"type": "STRING"}},
            "edits": {"type": "ARRAY", "items": {"type": "OBJECT", "properties": {
                "find": {"type": "STRING"}, "replace": {"type": "STRING"}}, "required": ["find", "replace"]}}},
            "required": ["summary", "edits"]}
        label, txt = VajraMultiRoleAgent._gemini(prompt, schema=schema, max_tokens=16384)
        data = VajraMultiRoleAgent._parse_json(txt) if label else None
        if not data:
            return {"ok": False, "msg": "AI se sahi jawab nahi mila: " + str(txt)[:120]}
        data["ok"], data["label"] = True, label
        return data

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
