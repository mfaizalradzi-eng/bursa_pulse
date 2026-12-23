"""English-only consolidated Telegram bot with atomic SQLite alert_claims (zero double sends)."""
from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any

import httpx

import config
import db
import scoring

SCHEDULER_STATE: dict[str, Any] = {
    "alive": False,
    "last_tick_myt": None,
    "last_error": None,
}


def clean_bot_token(raw: str) -> str:
    t = str(raw or "").strip().strip('"').strip("'").replace(" ", "")
    if t.lower().startswith("bot") and ":" in t:
        t = t[3:]
    return t


def clean_chat_id(raw: str) -> str:
    return str(raw or "").strip().strip('"').strip("'").replace(" ", "")


def valid_hhmm(val: str, fallback: str) -> str:
    s = str(val or "").strip()
    if len(s) == 5 and s[2] == ":" and s[:2].isdigit() and s[3:].isdigit():
        hh, mm = int(s[:2]), int(s[3:])
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            return f"{hh:02d}:{mm:02d}"
    return fallback


def mask_secret(val: str, keep_tail: int = 4) -> str:
    if not val:
        return ""
    return "*" * len(val) if len(val) <= keep_tail else "****" + val[-keep_tail:]


def get_credentials(cfg: dict[str, Any] | None = None) -> tuple[str, str, str]:
    c = cfg if cfg is not None else db.get_setting("telegram", config.DEFAULT_TG_SETTINGS)
    tok_app = clean_bot_token(c.get("bot_token", ""))
    chat_app = clean_chat_id(c.get("chat_id", ""))
    tok_env = clean_bot_token(os.getenv("TELEGRAM_BOT_TOKEN", ""))
    chat_env = clean_chat_id(os.getenv("TELEGRAM_CHAT_ID", ""))
    if tok_app and chat_app:
        return tok_app, chat_app, "app"
    tok = tok_app or tok_env
    chat = chat_app or chat_env
    src = "app" if tok_app else ("env" if tok_env else "none")
    return tok, chat, src


def public_config() -> dict[str, Any]:
    c = db.get_setting("telegram", config.DEFAULT_TG_SETTINGS)
    tok, chat, src = get_credentials(c)
    return {
        "has_token": bool(tok),
        "token_masked": mask_secret(tok, 4) if src == "app" else ("ENV" if src == "env" else ""),
        "token_source": src,
        "has_chat_id": bool(chat),
        "chat_id_masked": mask_secret(chat, 4) if chat else "",
        "enabled": bool(c.get("enabled", True)),
        "slots": c.get("slots", config.DEFAULT_TG_SETTINGS["slots"]),
        "times": c.get("times", config.DEFAULT_TG_SETTINGS["times"]),
        "scheduler_alive": bool(SCHEDULER_STATE["alive"]),
        "last_tick_myt": SCHEDULER_STATE["last_tick_myt"],
        "last_error": SCHEDULER_STATE["last_error"],
        "volume_persistent": config.VOLUME_MOUNTED,
        "allow_external_cron": config.ALLOW_EXTERNAL_CRON,
        "recent_claims": db.list_alert_claims(12),
    }


def _format_api_error(status_code: int, body: str) -> str:
    desc = ""
    try:
        desc = str(json.loads(body).get("description") or "").strip()
    except Exception:
        desc = (body or "")[:140]
    low = desc.lower()
    hint = ""
    if status_code == 401 or "unauthorized" in low:
        hint = "Verify Bot Token from @BotFather."
    elif "chat not found" in low:
        hint = "Send 'hi' to the bot first and verify your numeric Chat ID."
    elif status_code == 403 or "blocked" in low:
        hint = "Tap Start in Telegram or ensure bot is still inside the group/channel."
    return f"Telegram ({status_code}): {desc}" + (f" — {hint}" if hint else "")


def build_message(slot: str) -> str:
    """Single consolidated English message — strictly enforces Risk Gate (NO fallback bypass!)."""
    enriched = scoring.build_enriched_stocks()
    model = db.get_setting("model_state", {})
    bench = db.get_setting("benchmark", {})
    mode = model.get("mode", "COLLECT_ONLY")
    win_str = f"{float(model['win_rate']):.1f}% (n={model['evaluated']})" if model.get("win_rate") is not None else f"Collecting ({model.get('evaluated', 0)}/{model.get('min_samples', 30)})"
    klci_str = f"{bench['price']:.1f} ({bench['ret30d']:+.2f}% 30d)" if bench.get("price") is not None and bench.get("ret30d") is not None else "Not synced"

    all_picks = scoring.get_eligible_top_picks(enriched, shariah_only=False, limit=3)
    sh_picks = scoring.get_eligible_top_picks(enriched, shariah_only=True, limit=3)

    ok_cnt = sum(1 for s in enriched if s["eligible"])
    watch_cnt = sum(1 for s in enriched if s["risk"]["level"] == "WATCH")
    blk_cnt = sum(1 for s in enriched if s["risk"]["blocked"])

    header = {
        "morning": "BURSA PULSE • MORNING BRIEF",
        "midday": "BURSA PULSE • MIDDAY CHECK",
        "post": "BURSA PULSE • POST-MARKET SUMMARY",
        "test": "BURSA PULSE • TEST ALERT OK",
    }.get(slot, f"BURSA PULSE • {slot.upper()}")

    def _fmt_picks(title: str, picks: list[dict[str, Any]]) -> list[str]:
        if not picks:
            return [f"{title}:", "  — No counters currently pass the Risk & Data Confidence Gate."]
        out = [f"{title}:"]
        for i, p in enumerate(picks, 1):
            sc = "S" if p["shariah"] else "C"
            chg = f"{p['changePct']:+.1f}%" if p["changePct"] is not None else "—"
            adtv = f"RM{p['adtvRm']/1e6:.2f}M" if p["adtvRm"] is not None else "—"
            out.append(
                f"  {i}. {p['ticker']} ({p['code']}) [{sc}] | RM{p['price']:.2f} ({chg}) | Conv {p['conv']}% | RSI {p['rsi14'] or '—'} | ADTV {adtv}"
            )
        return out

    # List top newly/actively blocked risk alerts (up to 4)
    blocked_names = [
        f"  • {s['ticker']} ({s['code']}): {s['risk']['blockFlags'][0]}"
        for s in enriched
        if s["risk"]["blocked"] and "UNPRICED" not in s["risk"]["blockFlags"] and "INSUFFICIENT_DATA" not in s["risk"]["blockFlags"]
    ][:4]

    lines = [
        f"{header} ({config.APP_VERSION})",
        f"Time: {config.now_myt_str()}",
        f"FBM KLCI: {klci_str}",
        f"Gate Summary: {ok_cnt} Eligible · {watch_cnt} Watch · {blk_cnt} Blocked",
        f"AI Mode: {mode} | {win_str}",
        "",
        *_fmt_picks("ALL ELIGIBLE PICKS", all_picks),
        "",
        *_fmt_picks("SHARIAH ELIGIBLE PICKS", sh_picks),
    ]
    if blocked_names:
        lines += ["", "ACTIVE RISK BLOCKS (Excluded):", *blocked_names]

    lines += ["", "Educational screener only — not financial advice."]
    return "\n".join(lines)[:3950]


async def send_telegram_raw(text: str, cfg: dict[str, Any] | None = None) -> tuple[bool, str]:
    token, chat_id, _ = get_credentials(cfg)
    if not token or not chat_id:
        return False, "Bot Token or Chat ID missing."
    if ":" not in token:
        return False, "Invalid Bot Token format (must contain ':')."
    try:
        async with httpx.AsyncClient(timeout=20) as client:
            r = await client.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={"chat_id": chat_id, "text": str(text)[:3950], "disable_web_page_preview": True},
            )
            if r.status_code == 200:
                SCHEDULER_STATE["last_error"] = None
                return True, "Sent OK"
            err = _format_api_error(r.status_code, r.text)
            SCHEDULER_STATE["last_error"] = err
            return False, err
    except Exception as e:
        err = f"Connection failed: {str(e).replace(token, '****')}"
        SCHEDULER_STATE["last_error"] = err
        return False, err


async def dispatch_claimed_alert(claim_date: str, slot: str, text: str | None = None, bypass_claim: bool = False) -> dict[str, Any]:
    """
    Single atomic send path used by internal scheduler, optional external cron, and release alert.
    Guarantees AT-MOST-ONCE delivery per (claim_date, slot) in SQLite.
    """
    if not bypass_claim:
        if not db.claim_alert_slot(claim_date, slot, max_retries=2):
            return {"ok": True, "skipped": True, "detail": f"Already claimed/sent for {claim_date}:{slot}"}
    msg = text if text is not None else build_message(slot)
    sent, detail = await send_telegram_raw(msg)
    if not bypass_claim:
        db.finish_alert_claim(claim_date, slot, sent, detail)
    return {"ok": sent, "sent": sent, "skipped": False, "detail": detail}


def slot_due(now_dt: datetime, target_hhmm: str) -> bool:
    hh, mm = int(target_hhmm[:2]), int(target_hhmm[3:])
    target_m = hh * 60 + mm
    cur_m = now_dt.hour * 60 + now_dt.minute
    return target_m <= cur_m <= target_m + 3


async def send_release_alert_once() -> None:
    """Only send release alert when /app/data persistent volume is mounted (prevents deploy-loop spam)."""
    if not config.VOLUME_MOUNTED:
        return
    cfg = db.get_setting("telegram", config.DEFAULT_TG_SETTINGS)
    tok, chat, _ = get_credentials(cfg)
    if not (cfg.get("enabled") and tok and chat):
        return
    text = "\n".join([
        f"BURSA PULSE • CLEAN RESET DEPLOYED ({config.APP_VERSION})",
        f"Time: {config.now_myt_str()}",
        "",
        "• SQLite atomic database active (double alerts permanently locked).",
        "• Zero dummy prices/news/signals — unverified data stays honestly N/A.",
        "• Single fail-closed Risk Gate (52W DD, falling knife, ADTV, QR PDF red flags).",
        "• Consolidated English Morning Brief (no colliding 08:30 news slot).",
        "• Collect-Only AI Learning until 30 real out-of-sample samples exist.",
    ])
    await dispatch_claimed_alert("release", config.APP_VERSION, text=text)
