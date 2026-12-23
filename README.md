# Bursa Pulse Beta v3.0.0

Clean modular reset of Bursa Pulse built on **FastAPI + SQLite (WAL)**.

## Key Changes from v2.4.0
- **Modular architecture**: `app.py`, `config.py`, `db.py`, `risk_gate.py`, `fetcher.py`, `scoring.py`, `portfolio.py`, `telegram_bot.py`, `static/`.
- **Zero dummy data**: No fake prices, no hardcoded news, no hardcoded signal history, no synthetic `0.92x–1.10x` Fair Value bands, and no `Math.random()` paper trade ticks. Unverified counters honestly show `N/A` / `UNVERIFIED`.
- **Unified fail-closed Risk Gate (`risk_gate.py`)**: Enforced across Screener, Top Radar, Portfolio Builder, Paper Trade Buys, and Telegram Briefs with **no fallback bypass**. Checks:
  1. Manual governance/legal flags (matched by ticker & 4-digit code; `0138.KL` / `MYEG.KL` pre-flagged).
  2. Bursa QR PDF red-flag scanner (PN17/GN3, event of default/sukuk, unpaid dividend, going concern, material litigation, trading suspension) with negation guard.
  3. Penny price floor (`< RM0.20`).
  4. 52-week drawdown (`>= 45%` block, `>= 30%` watch).
  5. Falling-knife daily drop (`<= -8%`).
  6. RSI 14 extremes (`<= 25` collapse, `>= 78` overbought).
  7. Fail-closed ADTV liquidity (missing volume OR `< RM500,000` is blocked).
  8. Data confidence (`INSUFFICIENT` blocked from Top Picks & Portfolio), `-30% EBIT` debt stress fail, and chronic loss + cash burn.
- **Double Telegram Alerts Fixed (`telegram_bot.py` + `db.py`)**:
  - Consolidated single English **Morning Brief** (`08:30 MYT`) instead of colliding `pre` + `news` slots.
  - Atomic SQLite `alert_claims` table (`PRIMARY KEY (claim_date, slot)`) claims before sending so overlapping deploys/workers cannot send twice.
  - `/api/cron/alert` returns `410 Gone` by default (`ALLOW_EXTERNAL_CRON=true` optional, still guarded by `alert_claims`).
  - Release alert is skipped when `/app/data` volume is not mounted (prevents deploy-loop spam).
  - Dead `BM` / `EN+BM` toggle and `Security PIN` UI completely removed.
- **Realistic Paper Trade (`portfolio.py`)**: Exact Bursa fees (RM3 platform + 0.03% brokerage + 0.03% clearing + RM1 stamp per RM1,000 block, capped RM1,000) enforced on deploy and every buy/sell lot; sells log real realized closed trades with net PnL.
- **Collect-Only AI Learning (`scoring.py`)**: Locks weights at baseline until `>= 30` real matured 30-day snapshots or closed trades exist, then gates updates via 70/30 chronological walk-forward validation.

## Railway Deploy Checklist
1. Push all files from this ZIP to the root of your GitHub repo (`main` branch).
2. Ensure **Railway Volume is mounted at `/app/data`** (confirm `"volume_persistent": true` on `/health`).
3. Keep **replicas = 1** (`--workers 1` is already in `Procfile` and `railway.json`).
4. Remove/disable any old external cron job hitting `/api/cron/alert`.
5. Open the **Settings** tab inside the app to save your Telegram Bot Token and Chat ID directly into SQLite (no PIN needed).
6. Tap **Sync Live** in the header and **Sync Fundamentals** in Settings to pull live `.KL` quotes, 52W ranges, ADTV, and multi-year statements from Yahoo Finance.
