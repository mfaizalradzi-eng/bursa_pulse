"""Bursa Pulse Beta v3.0.0 — FastAPI entrypoint, modular routes & atomic single-worker scheduler."""
from __future__ import annotations

import asyncio
import json
import os
import secrets
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
from fastapi import BackgroundTasks, FastAPI, File, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response

import config
import db
import fetcher
import portfolio
import scoring
import telegram_bot

FUND_SYNC_STATE: dict[str, Any] = {
    "running": False,
    "done": 0,
    "total": 0,
    "last_at": None,
    "last_error": None,
}


def _run_batch_fundamentals_sync(limit: int = 12, only_missing: bool = True) -> dict[str, Any]:
    if FUND_SYNC_STATE["running"]:
        return FUND_SYNC_STATE
    FUND_SYNC_STATE["running"] = True
    FUND_SYNC_STATE["last_error"] = None
    try:
        if only_missing:
            rows = db.query_all(
                "SELECT ticker FROM stocks s WHERE NOT EXISTS (SELECT 1 FROM fundamentals f WHERE f.ticker = s.ticker) "
                "ORDER BY CASE WHEN s.price IS NOT NULL THEN 0 ELSE 1 END, s.ticker LIMIT ?",
                (max(1, min(60, int(limit))),),
            )
        else:
            rows = db.query_all(
                "SELECT ticker FROM stocks ORDER BY CASE WHEN price IS NOT NULL THEN 0 ELSE 1 END, ticker LIMIT ?",
                (max(1, min(60, int(limit))),),
            )
        FUND_SYNC_STATE["total"] = len(rows)
        done = 0
        for r in rows:
            try:
                res = fetcher.fetch_fundamentals_yahoo(r["ticker"])
                if res:
                    done += 1
            except Exception as e:
                FUND_SYNC_STATE["last_error"] = str(e)[:140]
            FUND_SYNC_STATE["done"] = done
            import time
            time.sleep(0.45)  # Gentle throttle for Yahoo rate limits
        FUND_SYNC_STATE["last_at"] = config.now_myt_str()
        scoring.log_daily_eval_snapshots()
    finally:
        FUND_SYNC_STATE["running"] = False
    return FUND_SYNC_STATE


async def _scheduler_loop() -> None:
    telegram_bot.SCHEDULER_STATE["alive"] = True
    try:
        while True:
            try:
                now_dt = config.now_myt_dt()
                telegram_bot.SCHEDULER_STATE["last_tick_myt"] = now_dt.strftime("%Y-%m-%d %H:%M:%S MYT")
                if now_dt.weekday() < 5:  # Monday–Friday MYT
                    mins = now_dt.hour * 60 + now_dt.minute
                    sync_st = db.get_setting("sync_state", {})
                    # Gentle live price refresh every 10 mins during Bursa market hours (9:00–17:15 MYT)
                    if 540 <= mins <= 1035 and (mins % 10 == 0) and not sync_st.get("running"):
                        await asyncio.to_thread(fetcher.run_batch_price_sync, 30)

                    cfg = db.get_setting("telegram", config.DEFAULT_TG_SETTINGS)
                    tok, chat, _ = telegram_bot.get_credentials(cfg)
                    if cfg.get("enabled") and tok and chat:
                        today_str = now_dt.strftime("%Y-%m-%d")
                        slots = cfg.get("slots", {})
                        times = cfg.get("times", {})
                        for slot in ("morning", "midday", "post"):
                            if not slots.get(slot):
                                continue
                            if not telegram_bot.slot_due(now_dt, times.get(slot, "08:30")):
                                continue
                            # Atomic SQLite claim check BEFORE any side-effect or send
                            if not db.claim_alert_slot(today_str, slot, max_retries=2):
                                continue
                            if slot == "morning" and not db.get_setting("sync_state", {}).get("running"):
                                await asyncio.to_thread(fetcher.run_batch_price_sync, 30)
                            if slot == "post":
                                await asyncio.to_thread(scoring.run_learning_cycle, "post_market_auto")
                            msg = await asyncio.to_thread(telegram_bot.build_message, slot)
                            sent, detail = await telegram_bot.send_telegram_raw(msg, cfg)
                            db.finish_alert_claim(today_str, slot, sent, detail)
            except Exception as e:
                telegram_bot.SCHEDULER_STATE["last_error"] = str(e)[:200]
            await asyncio.sleep(25)
    finally:
        telegram_bot.SCHEDULER_STATE["alive"] = False


@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_db(seed_universe=True)
    stocks_cnt = (db.query_one("SELECT COUNT(*) AS c FROM stocks") or {"c": 0})["c"]
    st = db.get_setting("sync_state", {})
    st["running"] = False
    st["total"] = stocks_cnt
    db.set_setting("sync_state", st)

    task = asyncio.create_task(_scheduler_loop())
    asyncio.create_task(telegram_bot.send_release_alert_once())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = FastAPI(title=f"Bursa Pulse {config.APP_VERSION}", lifespan=lifespan)


@app.exception_handler(Exception)
async def _unhandled_exc(request, exc):
    err_id = secrets.token_hex(4)
    msg = f"[{err_id}] {type(exc).__name__}: {str(exc)[:200]}"
    telegram_bot.SCHEDULER_STATE["last_error"] = msg
    return JSONResponse(status_code=500, content={"ok": False, "error_id": err_id, "detail": msg})


# ---------- Static & PWA ----------

@app.get("/", response_class=HTMLResponse)
def home():
    html_path = config.STATIC_DIR / "index.html"
    if not html_path.exists():
        return HTMLResponse("<h1>static/index.html missing</h1>", status_code=500)
    return HTMLResponse(
        content=html_path.read_text(encoding="utf-8"),
        headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
    )


@app.get("/manifest.json")
def manifest():
    p = config.STATIC_DIR / "manifest.json"
    return FileResponse(p, media_type="application/json", headers={"Cache-Control": "no-store"})


@app.get("/logo.png")
def logo_png():
    p = config.STATIC_DIR / "logo.png"
    return FileResponse(p, media_type="image/png", headers={"Cache-Control": "public, max-age=86400"})


# ---------- Health & Screener ----------

@app.get("/health")
def health():
    return {
        "ok": True,
        "version": config.APP_VERSION,
        "time_myt": config.now_myt_str(),
        "storage": "sqlite",
        "db_path": str(config.DB_PATH),
        "volume_persistent": config.VOLUME_MOUNTED,
        "scheduler": telegram_bot.SCHEDULER_STATE,
        "sync": db.get_setting("sync_state", {}),
        "fund_sync": FUND_SYNC_STATE,
        "benchmark": db.get_setting("benchmark", {}),
        "allow_external_cron": config.ALLOW_EXTERNAL_CRON,
    }


@app.get("/api/screener")
def api_screener():
    enriched = scoring.build_enriched_stocks()
    return {
        "ok": True,
        "version": config.APP_VERSION,
        "stocks": enriched,
        "topRadarAll": scoring.get_eligible_top_picks(enriched, shariah_only=False, limit=1),
        "topRadarShariah": scoring.get_eligible_top_picks(enriched, shariah_only=True, limit=1),
        "model": db.get_setting("model_state", {}),
        "benchmark": db.get_setting("benchmark", {}),
        "sync": db.get_setting("sync_state", {}),
        "fund_sync": FUND_SYNC_STATE,
        "thresholds": db.get_setting("risk_thresholds", config.DEFAULT_RISK_THRESHOLDS),
        "volume_persistent": config.VOLUME_MOUNTED,
    }


# ---------- Sync (Yahoo Finance) ----------

@app.post("/api/sync")
def api_sync(background_tasks: BackgroundTasks, batch_size: int = 30):
    st = db.get_setting("sync_state", {})
    if st.get("running"):
        return {"ok": True, "status": "running", "sync": st}
    background_tasks.add_task(fetcher.run_batch_price_sync, max(5, min(60, int(batch_size))))
    return {"ok": True, "status": "started", "sync": st}


@app.get("/api/sync/status")
def api_sync_status():
    return {
        "sync": db.get_setting("sync_state", {}),
        "fund_sync": FUND_SYNC_STATE,
        "benchmark": db.get_setting("benchmark", {}),
    }


@app.post("/api/sync/fundamentals")
def api_sync_fundamentals(background_tasks: BackgroundTasks, limit: int = 12, only_missing: bool = True):
    if FUND_SYNC_STATE["running"]:
        return {"ok": True, "status": "running", "fund_sync": FUND_SYNC_STATE}
    background_tasks.add_task(_run_batch_fundamentals_sync, limit, only_missing)
    return {"ok": True, "status": "started", "fund_sync": FUND_SYNC_STATE}


@app.post("/api/quote/{ticker}")
def api_quote(ticker: str):
    res = fetcher.sync_single_quote(ticker)
    if not res.get("ok"):
        raise HTTPException(status_code=502, detail=res.get("detail") or "Quote fetch failed")
    return res


@app.get("/api/benchmark")
def api_benchmark(refresh: bool = False):
    b = fetcher.sync_klci_benchmark() if refresh else db.get_setting("benchmark", {})
    return {"ok": True, "benchmark": b}


# ---------- Stock Detail, Fundamentals & QR PDF Scanner ----------

@app.get("/api/fundamentals/{ticker}")
def api_get_fundamentals(ticker: str, refresh: bool = False):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    stock_row = db.query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not stock_row:
        raise HTTPException(status_code=404, detail=f"Ticker {tk} not found.")

    has_cache = db.query_one("SELECT ticker FROM fundamentals WHERE ticker = ?", (tk,)) is not None
    if refresh or not has_cache:
        fetcher.fetch_fundamentals_yahoo(tk)

    enriched = scoring.build_enriched_stocks()
    es = next((x for x in enriched if x["ticker"] == tk), None)
    fund_map = scoring.load_fundamentals_map()
    qr_map = scoring.load_qr_map()
    f = fund_map.get(tk)
    qr = qr_map.get(tk)

    # Log immutable snapshot once daily ONLY when real data exists
    if es and es["price"] and es["pillars"]["dataConfidence"] != "INSUFFICIENT":
        scoring.log_daily_eval_snapshots([es])

    return {
        "ok": True,
        "ticker": tk,
        "stock": es,
        "fundamentals": f,
        "qr": qr,
    }


@app.post("/api/fundamentals/{ticker}/upload-qr")
async def api_upload_qr(ticker: str, file: UploadFile = File(...)):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    if not db.query_one("SELECT ticker FROM stocks WHERE ticker = ?", (tk,)):
        raise HTTPException(status_code=404, detail=f"Ticker {tk} not found.")
    raw_bytes = await file.read()
    if not raw_bytes or len(raw_bytes) > 15 * 1024 * 1024:
        raise HTTPException(status_code=400, detail="PDF must be non-empty and <= 15MB.")
    parsed = fetcher.extract_qr_pdf_metrics(raw_bytes, filename=file.filename or "qr.pdf")
    if not parsed.get("ok"):
        raise HTTPException(status_code=400, detail=parsed.get("detail") or "PDF parse failed.")

    with db.tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO qr_extracts (ticker, filename, pages_read, total_pages, extract_json, red_flags_json, uploaded_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(ticker) DO UPDATE SET
                filename = excluded.filename,
                pages_read = excluded.pages_read,
                total_pages = excluded.total_pages,
                extract_json = excluded.extract_json,
                red_flags_json = excluded.red_flags_json,
                uploaded_at = excluded.uploaded_at
            """,
            (
                tk, parsed["filename"], parsed["pagesRead"], parsed["totalPages"],
                json.dumps(parsed["extract"]), json.dumps(parsed["redFlags"]), parsed["uploadedAt"],
            ),
        )
    return {"ok": True, "ticker": tk, "qr": parsed}


# ---------- Risk Gate, Manual Flags & Live News ----------

@app.get("/api/risk")
def api_risk_overview():
    enriched = scoring.build_enriched_stocks()
    blocked = [s for s in enriched if s["risk"]["blocked"]]
    watched = [s for s in enriched if s["risk"]["level"] == "WATCH"]
    return {
        "ok": True,
        "thresholds": db.get_setting("risk_thresholds", config.DEFAULT_RISK_THRESHOLDS),
        "manualFlags": list(db.get_manual_risk_flags().values()),
        "blocked": blocked,
        "watched": watched,
    }


@app.post("/api/risk-thresholds")
def api_set_risk_thresholds(payload: dict):
    cur = db.get_setting("risk_thresholds", dict(config.DEFAULT_RISK_THRESHOLDS))
    for k in (
        "min_price_rm", "min_adtv_rm", "max_52w_drawdown_pct",
        "watch_52w_drawdown_pct", "max_daily_drop_pct",
        "rsi_oversold_block", "rsi_overbought_block",
    ):
        if k in payload:
            try:
                cur[k] = float(payload[k]) if "rsi" not in k else int(payload[k])
            except Exception:
                raise HTTPException(status_code=400, detail=f"Invalid numeric value for {k}")
    db.set_setting("risk_thresholds", cur)
    return {"ok": True, "thresholds": cur}


@app.post("/api/risk-flags")
def api_upsert_risk_flag(payload: dict):
    tk = str(payload.get("ticker") or "").strip().upper()
    if not tk:
        raise HTTPException(status_code=400, detail="Ticker is required.")
    if payload.get("remove"):
        db.delete_manual_risk_flag(tk)
    else:
        db.upsert_manual_risk_flag(
            ticker=tk,
            flag=str(payload.get("flag") or "LEGAL/DEBT"),
            reason=str(payload.get("reason") or "Manual governance/distress exclusion."),
            exclude=bool(payload.get("exclude", True)),
        )
    return {"ok": True, "flags": list(db.get_manual_risk_flags().values())}


@app.get("/api/news")
def api_get_news():
    rows = db.query_all("SELECT * FROM news_cache ORDER BY fetched_at DESC, published_at DESC LIMIT 40")
    return {"ok": True, "items": rows}


@app.post("/api/news/refresh")
def api_refresh_news():
    watch = [r["ticker"] for r in db.query_all("SELECT ticker FROM watchlist")]
    res = fetcher.refresh_live_news(tickers=watch[:8] if watch else None, limit_tickers=8)
    rows = db.query_all("SELECT * FROM news_cache ORDER BY fetched_at DESC, published_at DESC LIMIT 40")
    return {**res, "items": rows}


# ---------- Watchlist, Stocks CRUD & CSV ----------

@app.post("/api/watchlist/toggle")
def api_toggle_watchlist(payload: dict):
    tk = str(payload.get("ticker") or "").strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    if not db.query_one("SELECT ticker FROM stocks WHERE ticker = ?", (tk,)):
        raise HTTPException(status_code=404, detail=f"Ticker {tk} not found.")
    exists = db.query_one("SELECT ticker FROM watchlist WHERE ticker = ?", (tk,))
    with db.tx(immediate=True) as conn:
        if exists:
            conn.execute("DELETE FROM watchlist WHERE ticker = ?", (tk,))
            saved = False
        else:
            conn.execute("INSERT INTO watchlist (ticker, added_at) VALUES (?, ?)", (tk, config.now_myt_str()))
            saved = True
    return {"ok": True, "ticker": tk, "saved": saved}


@app.post("/api/stocks")
def api_add_stock(payload: dict):
    tk = str(payload.get("ticker") or "").strip().upper()
    if not tk:
        raise HTTPException(status_code=400, detail="Ticker required.")
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    code = str(payload.get("code") or "").strip()
    if code.isdigit() and len(code) < 4:
        code = code.zfill(4)
    name = str(payload.get("name") or tk.replace(".KL", "")).strip()
    cat = str(payload.get("category") or "Main").strip()
    sh = 1 if payload.get("shariah") else 0
    fl = fetcher._safe_float(payload.get("fairLow"))
    fh = fetcher._safe_float(payload.get("fairHigh"))
    fv_src = "csv_manual" if (fl and fh and fl > 0 and fh >= fl) else "none"
    bg, fg = config.SECTOR_COLORS.get(cat, ("#334155", "#FFFFFF"))
    style_grp = db._infer_style_meta(cat, tk)

    with db.tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO stocks (ticker, code, name, category, style_group, shariah, domain, logo, bg, fg, fair_low, fair_high, fair_value_source, meta_source)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'custom')
            ON CONFLICT(ticker) DO UPDATE SET
                code = CASE WHEN excluded.code != '' THEN excluded.code ELSE stocks.code END,
                name = excluded.name,
                category = excluded.category,
                style_group = excluded.style_group,
                shariah = excluded.shariah,
                fair_low = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_low ELSE stocks.fair_low END,
                fair_high = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_high ELSE stocks.fair_high END,
                fair_value_source = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN 'csv_manual' ELSE stocks.fair_value_source END
            """,
            (tk, code, name, cat, style_grp, sh, str(payload.get("domain") or "").strip(), tk.replace(".KL", "")[:2], bg, fg, fl if fv_src != "none" else None, fh if fv_src != "none" else None, fv_src),
        )
    return {"ok": True, "ticker": tk}


@app.delete("/api/stocks/{ticker}")
def api_delete_stock(ticker: str):
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    with db.tx(immediate=True) as conn:
        conn.execute("DELETE FROM stocks WHERE ticker = ?", (tk,))
        conn.execute("DELETE FROM watchlist WHERE ticker = ?", (tk,))
    return {"ok": True, "deleted": tk}


@app.post("/api/upload-csv")
async def api_upload_csv(file: UploadFile = File(...), replace: bool = False):
    raw = (await file.read()).decode("utf-8-sig", errors="ignore")
    res = fetcher.import_csv_text(raw, replace_universe=replace)
    if not res.get("ok"):
        raise HTTPException(status_code=400, detail=res.get("detail") or "Invalid CSV.")
    return res


# ---------- Portfolio Builder & Realistic Paper Trade ----------

@app.get("/api/portfolio/plan")
def api_portfolio_plan(capital: float = 10000.0, style: str = "balanced", shariah: bool = False):
    return {"ok": True, "plan": portfolio.build_plan(capital, style, shariah)}


@app.get("/api/paper-trade")
def api_get_paper():
    return {"ok": True, "portfolio": portfolio.get_paper_state()}


@app.post("/api/paper-trade/deploy")
def api_deploy_paper(payload: dict):
    res = portfolio.deploy_plan(
        capital_rm=float(payload.get("capital") or 10000.0),
        style=str(payload.get("style") or "balanced"),
        shariah_only=bool(payload.get("shariah", False)),
    )
    if not res.get("ok"):
        raise HTTPException(status_code=400, detail=res.get("detail") or "Deploy failed.")
    return res


@app.post("/api/paper-trade/order")
def api_paper_order(payload: dict):
    res = portfolio.trade_lot(
        ticker=str(payload.get("ticker") or ""),
        delta_lots=int(payload.get("delta_lots") or 0),
    )
    if not res.get("ok"):
        raise HTTPException(status_code=400, detail=res.get("detail") or "Order failed.")
    return res


@app.post("/api/paper-trade/mtm")
def api_paper_mtm():
    return {"ok": True, "portfolio": portfolio.mark_to_market()}


@app.post("/api/settings/fees")
def api_set_fees(payload: dict):
    cur = db.get_setting("fee_config", dict(config.DEFAULT_FEE_CONFIG))
    for k in ("platform_fee_rm", "commission_pct", "clearing_pct", "stamp_per_1k_rm", "stamp_cap_rm"):
        if k in payload:
            try:
                cur[k] = float(payload[k])
            except Exception:
                raise HTTPException(status_code=400, detail=f"Invalid fee value for {k}")
    db.set_setting("fee_config", cur)
    return {"ok": True, "feeConfig": cur}


# ---------- AI Learning Engine (Collect-Only / Walk-Forward) ----------

@app.get("/api/learning")
def api_get_learning():
    return {
        "ok": True,
        "model": db.get_setting("model_state", {}),
        "snapshots": db.query_all("SELECT * FROM eval_snapshots ORDER BY id DESC LIMIT 30"),
        "closedTrades": db.query_all("SELECT * FROM closed_trades ORDER BY id DESC LIMIT 30"),
        "audit": db.query_all("SELECT * FROM learning_audit ORDER BY id DESC LIMIT 20"),
    }


@app.post("/api/learn")
def api_run_learn():
    m = scoring.run_learning_cycle(trigger="manual")
    return {"ok": True, "model": m}


@app.post("/api/learning/rollback")
def api_rollback():
    res = scoring.rollback_model()
    if not res.get("ok"):
        raise HTTPException(status_code=404, detail=res.get("detail") or "No baseline.")
    return res


# ---------- Telegram (In-App Setup, No PIN, Single Morning Slot, Atomic Lock) ----------

@app.get("/api/telegram/config")
def api_tg_get():
    return telegram_bot.public_config()


@app.post("/api/telegram/config")
def api_tg_save(payload: dict):
    cur = db.get_setting("telegram", dict(config.DEFAULT_TG_SETTINGS))
    new_tok = telegram_bot.clean_bot_token(payload.get("bot_token") or "")
    new_chat = telegram_bot.clean_chat_id(payload.get("chat_id") or "")
    if new_tok and ":" not in new_tok:
        raise HTTPException(status_code=400, detail="Invalid Bot Token format (must contain ':').")
    if new_chat and not (new_chat.lstrip("-").isdigit() or new_chat.startswith("@")):
        raise HTTPException(status_code=400, detail="Invalid Chat ID (use numeric ID, -100..., or @channel).")
    if new_tok:
        cur["bot_token"] = new_tok
    if new_chat:
        cur["chat_id"] = new_chat
    if "enabled" in payload:
        cur["enabled"] = bool(payload["enabled"])
    if isinstance(payload.get("slots"), dict):
        cur_slots = cur.setdefault("slots", {})
        for k in ("morning", "midday", "post"):
            if k in payload["slots"]:
                cur_slots[k] = bool(payload["slots"][k])
    if isinstance(payload.get("times"), dict):
        cur_times = cur.setdefault("times", {})
        for k in ("morning", "midday", "post"):
            if k in payload["times"]:
                cur_times[k] = telegram_bot.valid_hhmm(payload["times"][k], cur_times.get(k, "08:30"))
    db.set_setting("telegram", cur)
    return {"ok": True, "config": telegram_bot.public_config()}


@app.get("/api/telegram/preview")
def api_tg_preview(slot: str = "morning"):
    return {"ok": True, "slot": slot, "text": telegram_bot.build_message(slot)}


@app.post("/api/telegram/test")
async def api_tg_test(payload: dict | None = None):
    cfg = db.get_setting("telegram", dict(config.DEFAULT_TG_SETTINGS))
    if isinstance(payload, dict):
        ov_t = telegram_bot.clean_bot_token(payload.get("bot_token") or "")
        ov_c = telegram_bot.clean_chat_id(payload.get("chat_id") or "")
        if ov_t:
            cfg["bot_token"] = ov_t
        if ov_c:
            cfg["chat_id"] = ov_c
    msg = telegram_bot.build_message("test")
    sent, detail = await telegram_bot.send_telegram_raw(msg, cfg)
    return {"ok": sent, "sent": sent, "detail": detail}


@app.get("/api/telegram/diag")
async def api_tg_diag():
    info = telegram_bot.public_config()
    tok, chat, src = telegram_bot.get_credentials()
    if not tok:
        return {"ok": False, "config": info, "detail": "No Bot Token configured."}
    try:
        async with httpx.AsyncClient(timeout=12) as client:
            r = await client.get(f"https://api.telegram.org/bot{tok}/getMe")
            body = r.json() if "json" in (r.headers.get("content-type") or "") else {"raw": r.text[:160]}
            return {"ok": r.status_code == 200, "source": src, "has_chat_id": bool(chat), "getMe": body, "config": info}
    except Exception as e:
        return {"ok": False, "source": src, "detail": str(e).replace(tok, "****"), "config": info}


@app.post("/api/cron/alert")
async def api_legacy_cron_alert(slot: str = "morning"):
    """Disabled by default to prevent double alerts with internal scheduler."""
    if not config.ALLOW_EXTERNAL_CRON:
        return JSONResponse(
            status_code=410,
            content={
                "ok": False,
                "detail": "External cron disabled by default in v3.0.0 because the internal scheduler owns alerts. Remove any external cron calling /api/cron/alert.",
            },
        )
    if slot not in ("morning", "midday", "post"):
        raise HTTPException(status_code=400, detail="slot must be morning, midday, or post")
    res = await telegram_bot.dispatch_claimed_alert(config.today_myt_str(), slot)
    return res


@app.post("/api/reset")
def api_reset():
    db.reset_database_to_defaults()
    return {"ok": True, "version": config.APP_VERSION}
