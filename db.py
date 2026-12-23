"""SQLite storage layer for Bursa Pulse v3.0.0 with WAL mode & atomic alert_claims lock."""
from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any

import config

_LOCK = threading.RLock()


def _connect(db_path=None) -> sqlite3.Connection:
    path = str(db_path or config.DB_PATH)
    conn = sqlite3.connect(path, timeout=30.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=15000;")
    return conn


@contextmanager
def tx(immediate: bool = False):
    with _LOCK:
        conn = _connect()
        try:
            conn.execute("BEGIN IMMEDIATE;" if immediate else "BEGIN;")
            yield conn
            if conn.in_transaction:
                conn.execute("COMMIT;")
        except Exception:
            try:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
            except Exception:
                pass
            raise
        finally:
            conn.close()


def query_all(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    with _LOCK:
        conn = _connect()
        try:
            rows = conn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()


def query_one(sql: str, params: tuple = ()) -> dict[str, Any] | None:
    with _LOCK:
        conn = _connect()
        try:
            row = conn.execute(sql, params).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()


def init_db(seed_universe: bool = True) -> None:
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    with _LOCK:
        schema_conn = _connect()
        try:
            schema_conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS stocks (
                ticker TEXT PRIMARY KEY,
                code TEXT NOT NULL DEFAULT '',
                name TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'Main',
                style_group TEXT NOT NULL DEFAULT 'Value',
                shariah INTEGER NOT NULL DEFAULT 0,
                domain TEXT NOT NULL DEFAULT '',
                logo TEXT NOT NULL DEFAULT 'KL',
                bg TEXT NOT NULL DEFAULT '#334155',
                fg TEXT NOT NULL DEFAULT '#FFFFFF',
                price REAL,
                change_pct REAL,
                high_52w REAL,
                low_52w REAL,
                drawdown_52w_pct REAL,
                ema20 REAL,
                ema50 REAL,
                rsi14 INTEGER,
                adtv_rm REAL,
                pe REAL,
                pb REAL,
                div_yield_pct REAL,
                fair_low REAL,
                fair_high REAL,
                fair_value_source TEXT NOT NULL DEFAULT 'none',
                spark_json TEXT NOT NULL DEFAULT '[]',
                price_source TEXT NOT NULL DEFAULT 'none',
                price_updated_at TEXT,
                meta_source TEXT NOT NULL DEFAULT 'directory',
                note TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS fundamentals (
                ticker TEXT PRIMARY KEY,
                yahoo_symbol TEXT NOT NULL DEFAULT '',
                sector_model TEXT NOT NULL DEFAULT 'GENERAL',
                sector TEXT NOT NULL DEFAULT '',
                industry TEXT NOT NULL DEFAULT '',
                summary TEXT NOT NULL DEFAULT '',
                raw_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS qr_extracts (
                ticker TEXT PRIMARY KEY,
                filename TEXT NOT NULL,
                pages_read INTEGER NOT NULL DEFAULT 0,
                total_pages INTEGER NOT NULL DEFAULT 0,
                extract_json TEXT NOT NULL DEFAULT '{}',
                red_flags_json TEXT NOT NULL DEFAULT '[]',
                uploaded_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS manual_risk_flags (
                ticker TEXT PRIMARY KEY,
                flag TEXT NOT NULL,
                exclude INTEGER NOT NULL DEFAULT 1,
                reason TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS alert_claims (
                claim_date TEXT NOT NULL,
                slot TEXT NOT NULL,
                status TEXT NOT NULL,
                retries INTEGER NOT NULL DEFAULT 0,
                detail TEXT NOT NULL DEFAULT '',
                claimed_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (claim_date, slot)
            );

            CREATE TABLE IF NOT EXISTS eval_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker TEXT NOT NULL,
                snap_date TEXT NOT NULL,
                logged_at TEXT NOT NULL,
                entry_price REAL NOT NULL,
                category TEXT NOT NULL DEFAULT 'Other',
                sector_model TEXT NOT NULL DEFAULT 'GENERAL',
                quality_score REAL,
                cashflow_score REAL,
                valuation_score REAL,
                trend_score REAL,
                timing_score REAL,
                data_confidence TEXT NOT NULL DEFAULT 'INSUFFICIENT',
                risk_blocked INTEGER NOT NULL DEFAULT 0,
                verdict TEXT NOT NULL DEFAULT '',
                klci_entry REAL,
                matured INTEGER NOT NULL DEFAULT 0,
                exit_price REAL,
                forward_ret_pct REAL,
                klci_ret_pct REAL,
                matured_at TEXT,
                UNIQUE (ticker, snap_date)
            );

            CREATE TABLE IF NOT EXISTS paper_account (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                capital_rm REAL NOT NULL DEFAULT 10000.0,
                cash_rm REAL NOT NULL DEFAULT 10000.0,
                total_fees_rm REAL NOT NULL DEFAULT 0.0,
                style TEXT NOT NULL DEFAULT 'balanced',
                shariah_only INTEGER NOT NULL DEFAULT 0,
                deployed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS paper_positions (
                ticker TEXT PRIMARY KEY,
                lots INTEGER NOT NULL,
                avg_price REAL NOT NULL,
                curr_price REAL NOT NULL,
                entry_fees_rm REAL NOT NULL DEFAULT 0.0,
                shariah INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS closed_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ticker TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'Other',
                lots INTEGER NOT NULL,
                entry_price REAL NOT NULL,
                exit_price REAL NOT NULL,
                gross_pnl_rm REAL NOT NULL,
                fees_rm REAL NOT NULL,
                net_pnl_rm REAL NOT NULL,
                net_ret_pct REAL NOT NULL,
                reason TEXT NOT NULL DEFAULT 'manual_sell',
                closed_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS equity_curve (
                snap_date TEXT PRIMARY KEY,
                equity_rm REAL NOT NULL,
                cash_rm REAL NOT NULL,
                market_val_rm REAL NOT NULL,
                klci_price REAL,
                recorded_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS learning_audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ran_at TEXT NOT NULL,
                trigger TEXT NOT NULL,
                mode TEXT NOT NULL,
                source TEXT NOT NULL,
                samples INTEGER NOT NULL,
                guard TEXT NOT NULL,
                win_rate REAL,
                avg_ret REAL,
                klci_ret REAL,
                alpha_pct REAL,
                max_dd_pct REAL,
                note TEXT NOT NULL DEFAULT ''
            );

            CREATE TABLE IF NOT EXISTS news_cache (
                id TEXT PRIMARY KEY,
                ticker TEXT NOT NULL,
                title TEXT NOT NULL,
                publisher TEXT NOT NULL DEFAULT '',
                link TEXT NOT NULL DEFAULT '',
                published_at TEXT NOT NULL DEFAULT '',
                fetched_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS watchlist (
                ticker TEXT PRIMARY KEY,
                added_at TEXT NOT NULL
            );
            """
            )
        finally:
            schema_conn.close()

    with tx(immediate=True) as conn:
        # Ensure singleton paper account row
        conn.execute(
            "INSERT OR IGNORE INTO paper_account (id, capital_rm, cash_rm, total_fees_rm, style, shariah_only) "
            "VALUES (1, 10000.0, 10000.0, 0.0, 'balanced', 0)"
        )

        # Seed default settings if missing
        now = config.now_myt_str()
        defaults = {
            "telegram": config.DEFAULT_TG_SETTINGS,
            "risk_thresholds": config.DEFAULT_RISK_THRESHOLDS,
            "fee_config": config.DEFAULT_FEE_CONFIG,
            "benchmark": {"symbol": "^KLSE", "name": "FBM KLCI", "price": None, "ret30d": None, "updated_at": None},
            "sync_state": {"running": False, "cursor": 0, "batch_end": 0, "updated": 0, "total": 0, "last_at": None, "last_error": None},
            "model_baseline": {
                "weights": [
                    {"key": "quality", "label": "Business Quality (ROIC/ROE)", "weight": 30, "delta": 0.0},
                    {"key": "cashflow", "label": "Cash Flow & Resilience", "weight": 22, "delta": 0.0},
                    {"key": "valuation", "label": "Valuation (Real FV / P/B)", "weight": 20, "delta": 0.0},
                    {"key": "trend", "label": "EMA Trend", "weight": 15, "delta": 0.0},
                    {"key": "timing", "label": "RSI 14 Timing", "weight": 13, "delta": 0.0},
                ],
                "mode": "COLLECT_ONLY",
            },
            "model_state": {
                "mode": "COLLECT_ONLY",
                "win_rate": None,
                "avg_ret": None,
                "evaluated": 0,
                "snapshots_total": 0,
                "matured_count": 0,
                "min_samples": config.MIN_LEARNING_SAMPLES,
                "klci_ret_30d": None,
                "alpha_vs_klci": None,
                "max_drawdown": None,
                "last_cycle": None,
                "source_used": "none",
                "cat_accuracy": [],
                "weights": [
                    {"key": "quality", "label": "Business Quality (ROIC/ROE)", "weight": 30, "delta": 0.0},
                    {"key": "cashflow", "label": "Cash Flow & Resilience", "weight": 22, "delta": 0.0},
                    {"key": "valuation", "label": "Valuation (Real FV / P/B)", "weight": 20, "delta": 0.0},
                    {"key": "trend", "label": "EMA Trend", "weight": 15, "delta": 0.0},
                    {"key": "timing", "label": "RSI 14 Timing", "weight": 13, "delta": 0.0},
                ],
            },
        }
        for k, v in defaults.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings (key, value_json, updated_at) VALUES (?, ?, ?)",
                (k, json.dumps(v), now),
            )

        # Seed manual risk flags once (track seeded marker so user removals stick)
        seeded_rf = conn.execute("SELECT 1 FROM settings WHERE key = '_seeded_risk_flags'").fetchone()
        if not seeded_rf:
            for tk, info in config.DEFAULT_MANUAL_RISK_FLAGS.items():
                conn.execute(
                    "INSERT OR IGNORE INTO manual_risk_flags (ticker, flag, exclude, reason, updated_at) VALUES (?, ?, ?, ?, ?)",
                    (tk, info["flag"], 1 if info["exclude"] else 0, info["reason"], now),
                )
            conn.execute(
                "INSERT INTO settings (key, value_json, updated_at) VALUES ('_seeded_risk_flags', 'true', ?)",
                (now,),
            )

        # Seed metadata-only Bursa core universe ONLY if stocks table is empty
        if seed_universe:
            cnt = conn.execute("SELECT COUNT(*) AS c FROM stocks").fetchone()["c"]
            if cnt == 0:
                for code, sym, name, cat, sh, domain in config.BURSA_CORE_DIRECTORY:
                    ticker = f"{sym}.KL".upper()
                    bg, fg = config.SECTOR_COLORS.get(cat, ("#334155", "#FFFFFF"))
                    style_grp = _infer_style_meta(cat, ticker)
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO stocks
                        (ticker, code, name, category, style_group, shariah, domain, logo, bg, fg, meta_source)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'directory')
                        """,
                        (ticker, code, name, cat, style_grp, 1 if sh else 0, domain, sym[:2].upper(), bg, fg),
                    )


def _infer_style_meta(category: str, ticker: str, div_yield: float | None = None, pe: float | None = None) -> str:
    c = (category or "").lower()
    t = (ticker or "").upper()
    if "etf" in c or "ETF" in t or "reit" in c:
        return "ETF/REIT"
    if any(k in c for k in ("plantation", "energy", "commodity", "oil", "gas", "metal", "mining")):
        return "Commodity"
    if any(k in c for k in ("utilities", "healthcare", "consumer")):
        return "Defensive"
    if any(k in c for k in ("tech", "telco")) or (pe is not None and pe > 22 and (div_yield or 0) < 3.5):
        return "Growth"
    if div_yield is not None and div_yield >= 4.5:
        return "Dividend"
    return "Value"


def get_setting(key: str, default: Any = None) -> Any:
    row = query_one("SELECT value_json FROM settings WHERE key = ?", (key,))
    if not row:
        return default
    try:
        return json.loads(row["value_json"])
    except Exception:
        return default


def set_setting(key: str, value: Any) -> None:
    with tx(immediate=True) as conn:
        conn.execute(
            "INSERT INTO settings (key, value_json, updated_at) VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
            (key, json.dumps(value), config.now_myt_str()),
        )


def get_manual_risk_flags() -> dict[str, dict[str, Any]]:
    rows = query_all("SELECT ticker, flag, exclude, reason, updated_at FROM manual_risk_flags ORDER BY ticker")
    return {
        r["ticker"]: {
            "ticker": r["ticker"],
            "flag": r["flag"],
            "exclude": bool(r["exclude"]),
            "reason": r["reason"],
            "updatedAt": r["updated_at"],
        }
        for r in rows
    }


def upsert_manual_risk_flag(ticker: str, flag: str, reason: str, exclude: bool = True) -> None:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    with tx(immediate=True) as conn:
        conn.execute(
            "INSERT INTO manual_risk_flags (ticker, flag, exclude, reason, updated_at) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(ticker) DO UPDATE SET flag = excluded.flag, exclude = excluded.exclude, "
            "reason = excluded.reason, updated_at = excluded.updated_at",
            (tk, flag.strip().upper() or "MANUAL", 1 if exclude else 0, reason.strip(), config.now_myt_str()),
        )


def delete_manual_risk_flag(ticker: str) -> None:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    with tx(immediate=True) as conn:
        conn.execute("DELETE FROM manual_risk_flags WHERE ticker = ?", (tk,))


def claim_alert_slot(claim_date: str, slot: str, max_retries: int = 2) -> bool:
    """
    Atomically claim (claim_date, slot) BEFORE sending Telegram.
    Returns True ONLY for the single caller allowed to send.
    Eliminates duplicate sends across overlap deploys, multiple workers, or external crons.
    """
    now = config.now_myt_str()
    with tx(immediate=True) as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO alert_claims (claim_date, slot, status, retries, detail, claimed_at, updated_at) "
            "VALUES (?, ?, 'sending', 0, '', ?, ?)",
            (claim_date, slot, now, now),
        )
        if cur.rowcount == 1:
            return True
        # Allow retry ONLY if previous attempt explicitly failed and hasn't exhausted max_retries
        cur2 = conn.execute(
            "UPDATE alert_claims SET status = 'sending', retries = retries + 1, updated_at = ? "
            "WHERE claim_date = ? AND slot = ? AND status = 'failed' AND retries < ?",
            (now, claim_date, slot, max_retries),
        )
        return cur2.rowcount == 1


def finish_alert_claim(claim_date: str, slot: str, sent: bool, detail: str) -> None:
    status = "sent" if sent else "failed"
    with tx(immediate=True) as conn:
        conn.execute(
            "UPDATE alert_claims SET status = ?, detail = ?, updated_at = ? WHERE claim_date = ? AND slot = ?",
            (status, str(detail)[:300], config.now_myt_str(), claim_date, slot),
        )


def list_alert_claims(limit: int = 20) -> list[dict[str, Any]]:
    return query_all(
        "SELECT claim_date, slot, status, retries, detail, claimed_at, updated_at "
        "FROM alert_claims ORDER BY claimed_at DESC, claim_date DESC LIMIT ?",
        (int(limit),),
    )


def reset_database_to_defaults() -> None:
    with tx(immediate=True) as conn:
        for tbl in (
            "stocks", "fundamentals", "qr_extracts", "manual_risk_flags",
            "eval_snapshots", "paper_positions", "closed_trades",
            "equity_curve", "learning_audit", "news_cache", "watchlist",
        ):
            conn.execute(f"DELETE FROM {tbl}")
        conn.execute("DELETE FROM settings WHERE key IN ('_seeded_risk_flags', 'model_state', 'model_baseline', 'benchmark', 'sync_state')")
        conn.execute(
            "UPDATE paper_account SET capital_rm = 10000.0, cash_rm = 10000.0, total_fees_rm = 0.0, "
            "style = 'balanced', shariah_only = 0, deployed_at = NULL WHERE id = 1"
        )
    init_db(seed_universe=True)
