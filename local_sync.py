#!/usr/bin/env python3
"""
Bursa Pulse Beta v3.0.6 — Automated Local Sync Bridge.
Bypasses Railway shared-IP Yahoo blocks (429/403) using either:
  1) --source yahoo   (Residential IP, pure Python stdlib — ZERO pip install!)
  2) --source moomoo  (Local Moomoo OpenD TCP 127.0.0.1:11111 via `pip install moomoo-api`)

Default `--mode auto` syncs ALL of the following in a single command:
  1. FBM KLCI (^KLSE) benchmark
  2. Unpriced counters + missing OHLCV/ADTV (P-only) rows
  3. Missing/stale fundamentals via Yahoo v10/quoteSummary (1 call/counter)

Examples:
  python local_sync.py --url https://your-app.up.railway.app --key YOUR_KEY
  python local_sync.py --url https://your-app.up.railway.app --key YOUR_KEY --mode fundamentals
  python local_sync.py --url https://your-app.up.railway.app --key YOUR_KEY --source moomoo
  python local_sync.py --url https://your-app.up.railway.app --key YOUR_KEY --loop 1800
"""
from __future__ import annotations

import argparse
import datetime as dt
import http.cookiejar
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

YAHOO_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
QS_MODULES = (
    "price,assetProfile,financialData,defaultKeyStatistics,summaryDetail,"
    "incomeStatementHistory,balanceSheetHistory,cashflowStatementHistory"
)


def http_json(
    url: str,
    method: str = "GET",
    headers: dict | None = None,
    payload: dict | None = None,
    timeout: int = 25,
) -> dict:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    hdrs = {"Accept": "application/json", "User-Agent": YAHOO_UA}
    if payload is not None:
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class YahooCrumbClient:
    """Stdlib cookie+crumb session for Yahoo v10/finance/quoteSummary (zero pip installs)."""

    def __init__(self) -> None:
        self.cj = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.cj))
        self.crumb: str | None = None
        self.crumb_ts: float = 0.0

    def _get_raw(self, url: str, timeout: int = 18) -> tuple[int, str]:
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": YAHOO_UA,
                "Accept": "application/json,text/plain,*/*",
                "Accept-Language": "en-US,en;q=0.9",
                "Origin": "https://finance.yahoo.com",
                "Referer": "https://finance.yahoo.com/",
            },
        )
        try:
            with self.opener.open(req, timeout=timeout) as resp:
                return int(resp.status), resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", errors="replace")
            except Exception:
                pass
            return int(e.code), body

    def ensure_crumb(self, force: bool = False) -> str | None:
        if not force and self.crumb and (time.monotonic() - self.crumb_ts) < 1200:
            return self.crumb
        try:
            self._get_raw("https://fc.yahoo.com", timeout=10)
        except Exception:
            pass
        for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
            try:
                sc, body = self._get_raw(f"https://{host}/v1/test/getcrumb", timeout=12)
                c = body.strip()
                if sc == 200 and c and "<" not in c and len(c) <= 64:
                    self.crumb = c
                    self.crumb_ts = time.monotonic()
                    return c
            except Exception:
                continue
        return None

    def fetch_quote_summary(self, sym: str, host_idx: int = 0) -> tuple[str, dict | None, int]:
        crumb = self.ensure_crumb(force=False)
        if not crumb:
            return "no_crumb", None, 0
        for attempt in range(2):
            host = "query1.finance.yahoo.com" if (host_idx + attempt) % 2 == 0 else "query2.finance.yahoo.com"
            q_sym = urllib.parse.quote(sym)
            q_cr = urllib.parse.quote(crumb)
            url = f"https://{host}/v10/finance/quoteSummary/{q_sym}?modules={QS_MODULES}&crumb={q_cr}"
            try:
                sc, body = self._get_raw(url, timeout=18)
            except Exception:
                return "error", None, 0
            if sc == 429:
                return "rate_limit", None, 429
            if sc in (401, 403):
                if attempt == 0:
                    crumb = self.ensure_crumb(force=True)
                    if not crumb:
                        return "blocked", None, sc
                    continue
                return "blocked", None, sc
            if sc == 404:
                return "not_found", None, 404
            if sc != 200:
                return "error", None, sc
            try:
                data = json.loads(body)
                res_list = ((data.get("quoteSummary") or {}).get("result")) or []
                if not res_list:
                    return "empty", None, 200
                return "ok", res_list[0], 200
            except Exception:
                return "error", None, 200
        return "error", None, 0


def fetch_yahoo_chart(sym: str, range_str: str = "1y", host_idx: int = 0) -> dict | None:
    host = "query1.finance.yahoo.com" if host_idx % 2 == 0 else "query2.finance.yahoo.com"
    url = f"https://{host}/v8/finance/chart/{urllib.parse.quote(sym)}?range={range_str}&interval=1d"
    try:
        data = http_json(url, timeout=15)
        res_list = ((data.get("chart") or {}).get("result")) or []
        if not res_list:
            return None
        res = res_list[0] or {}
        q = (((res.get("indicators") or {}).get("quote")) or [{}])[0] or {}
        closes = q.get("close") or []
        if not closes:
            return None
        return {
            "closes": closes,
            "highs": q.get("high") or [],
            "lows": q.get("low") or [],
            "volumes": q.get("volume") or [],
            "timestamps": res.get("timestamp") or [],
            "meta": res.get("meta") or {},
        }
    except urllib.error.HTTPError as e:
        if e.code == 429:
            print("  [429] Yahoo rate-limit hit locally, sleeping 25s...")
            time.sleep(25)
        return None
    except Exception:
        return None


def push_chunk(base_url: str, key: str, items: list[dict], source: str, benchmark: dict | None = None) -> dict:
    body: dict = {"source": source, "items": items}
    if benchmark:
        body["benchmark"] = benchmark
    return http_json(
        f"{base_url.rstrip('/')}/api/sync/push",
        method="POST",
        headers={"X-Sync-Key": key},
        payload=body,
        timeout=35,
    )


def push_fund_chunk(base_url: str, key: str, items: list[dict], source: str) -> dict:
    return http_json(
        f"{base_url.rstrip('/')}/api/sync/push-fundamentals",
        method="POST",
        headers={"X-Sync-Key": key},
        payload={"source": source, "items": items},
        timeout=45,
    )


def get_pending(base_url: str, key: str, mode: str, limit: int) -> list[dict]:
    url = f"{base_url.rstrip('/')}/api/sync/pending?mode={urllib.parse.quote(mode)}&limit={int(limit)}"
    resp = http_json(url, headers={"X-Sync-Key": key}, timeout=25)
    return resp.get("items") or []


def run_yahoo_prices(base_url: str, key: str, pending: list[dict], delay: float, chunk_size: int, dry_run: bool) -> None:
    bm_raw = fetch_yahoo_chart("^KLSE", range_str="3mo", host_idx=0)
    bm_payload = {"closes": bm_raw["closes"]} if bm_raw and bm_raw.get("closes") else None

    if not pending:
        if bm_payload and not dry_run:
            push_chunk(base_url, key, [], "local_yahoo", bm_payload)
        print("Prices/OHLCV: nothing pending.")
        return

    buf: list[dict] = []
    total_ok = 0
    for i, it in enumerate(pending, 1):
        sym = it.get("yahoo_symbol") or it["ticker"]
        chart = fetch_yahoo_chart(sym, range_str="1y", host_idx=i)
        if chart:
            buf.append({"ticker": it["ticker"], "code": it.get("code", ""), **chart})
            total_ok += 1
            print(f"[P {i}/{len(pending)}] OK {sym}")
        else:
            print(f"[P {i}/{len(pending)}] SKIP {sym}")

        if len(buf) >= chunk_size or (i == len(pending) and buf):
            if dry_run:
                print(f"  [DRY-RUN] Would push {len(buf)} price items")
            else:
                res = push_chunk(base_url, key, buf, "local_yahoo", bm_payload if bm_payload else None)
                bm_payload = None
                q = res.get("queue") or {}
                print(f"  -> PUSHED {res.get('updated', 0)} prices (priced: {q.get('priced_count')}/{q.get('total')}, OHLCV: {q.get('ohlcv_count')}, Fund: {q.get('fund_cached_count')})")
            buf = []
        time.sleep(max(0.15, delay))
    print(f"Prices done (Yahoo Local). Fetched {total_ok}/{len(pending)}.")


def run_yahoo_fundamentals(base_url: str, key: str, pending: list[dict], delay: float, chunk_size: int, dry_run: bool) -> None:
    if not pending:
        print("Fundamentals: nothing pending.")
        return
    yc = YahooCrumbClient()
    if not yc.ensure_crumb():
        print("WARNING: Could not obtain Yahoo crumb locally — skipping fundamentals pass.")
        return

    buf: list[dict] = []
    total_ok = 0
    rl_hits = 0
    for i, it in enumerate(pending, 1):
        sym = it.get("yahoo_symbol") or it["ticker"]
        status, qs, code = yc.fetch_quote_summary(sym, host_idx=i)
        if status == "ok" and qs:
            buf.append({"ticker": it["ticker"], "code": it.get("code", ""), "yahoo_symbol": sym, "qs_result": qs})
            total_ok += 1
            rl_hits = 0
            print(f"[F {i}/{len(pending)}] OK {sym}")
        elif status == "rate_limit":
            rl_hits += 1
            wait_s = min(120, 25 * rl_hits)
            print(f"[F {i}/{len(pending)}] 429 {sym} — backing off {wait_s}s...")
            if rl_hits >= 4:
                print("  Stopping fundamentals pass after 4 consecutive 429s.")
                break
            time.sleep(wait_s)
        else:
            print(f"[F {i}/{len(pending)}] SKIP {sym} ({status}:{code})")

        if len(buf) >= chunk_size or (i == len(pending) and buf):
            if dry_run:
                print(f"  [DRY-RUN] Would push {len(buf)} fundamentals")
            else:
                res = push_fund_chunk(base_url, key, buf, "local_yahoo_v10")
                q = res.get("queue") or {}
                print(f"  -> PUSHED {res.get('updated', 0)} fundamentals (cached: {q.get('fund_cached_count')}, pending: {q.get('fund_candidates_pending')})")
            buf = []
        time.sleep(max(0.45, delay))
    if buf and not dry_run:
        res = push_fund_chunk(base_url, key, buf, "local_yahoo_v10")
        q = res.get("queue") or {}
        print(f"  -> PUSHED {res.get('updated', 0)} fundamentals (cached: {q.get('fund_cached_count')}, pending: {q.get('fund_candidates_pending')})")
    print(f"Fundamentals done (Yahoo Local v10). Fetched {total_ok}/{len(pending)}.")


def run_moomoo(base_url: str, key: str, pending: list[dict], opend_host: str, opend_port: int, delay: float, chunk_size: int, dry_run: bool) -> None:
    try:
        from moomoo import OpenQuoteContext, KLType, AuType, RET_OK
    except ImportError:
        print("ERROR: `moomoo-api` not installed. Run: pip install moomoo-api", file=sys.stderr)
        sys.exit(2)

    end_d = dt.date.today()
    start_d = end_d - dt.timedelta(days=380)
    start_s, end_s = start_d.strftime("%Y-%m-%d"), end_d.strftime("%Y-%m-%d")

    ctx = OpenQuoteContext(host=opend_host, port=opend_port)
    try:
        bm_payload = None
        ret_bm, df_bm, _ = ctx.request_history_kline(
            "MY.800000",
            start=(end_d - dt.timedelta(days=95)).strftime("%Y-%m-%d"),
            end=end_s,
            ktype=KLType.K_DAY,
            autype=AuType.QFQ,
            max_count=80,
        )
        if ret_bm == RET_OK and df_bm is not None and len(df_bm) >= 2:
            bm_payload = {"closes": [float(x) for x in df_bm["close"].tolist()]}

        buf: list[dict] = []
        total_ok = 0
        for i, it in enumerate(pending, 1):
            code = str(it.get("code") or "").strip().upper()
            if not code:
                print(f"[{i}/{len(pending)}] SKIP {it['ticker']} (no 4-digit code)")
                continue
            if code.isdigit() and len(code) < 4:
                code = code.zfill(4)
            mm_sym = f"MY.{code}"
            ret, df, _ = ctx.request_history_kline(mm_sym, start=start_s, end=end_s, ktype=KLType.K_DAY, autype=AuType.QFQ, max_count=260)
            if ret == RET_OK and df is not None and len(df) >= 2:
                buf.append({
                    "ticker": it["ticker"],
                    "code": code,
                    "closes": [float(x) for x in df["close"].tolist()],
                    "highs": [float(x) for x in df["high"].tolist()],
                    "lows": [float(x) for x in df["low"].tolist()],
                    "volumes": [float(x) for x in df["volume"].tolist()],
                    "turnovers": [float(x) for x in df["turnover"].tolist()] if "turnover" in df.columns else [],
                })
                total_ok += 1
                print(f"[{i}/{len(pending)}] OK {mm_sym} ({len(df)} bars)")
            else:
                print(f"[{i}/{len(pending)}] SKIP {mm_sym}: {str(df)[:80]}")

            if len(buf) >= chunk_size or (i == len(pending) and buf):
                if dry_run:
                    print(f"  [DRY-RUN] Would push {len(buf)} items")
                else:
                    res = push_chunk(base_url, key, buf, "moomoo_opend", bm_payload if bm_payload else None)
                    bm_payload = None
                    q = res.get("queue") or {}
                    print(f"  -> PUSHED {res.get('updated', 0)} (priced: {q.get('priced_count')}/{q.get('total')}, OHLCV: {q.get('ohlcv_count')})")
                buf = []
            time.sleep(max(0.55, delay))
        print(f"Done (Moomoo OpenD). Fetched {total_ok}/{len(pending)}.")
    finally:
        ctx.close()


def run_once(args: argparse.Namespace) -> None:
    cs = max(1, min(50, args.chunk_size))
    if args.source == "moomoo":
        p_mode = "missing_ohlcv" if args.mode == "auto" else args.mode
        pending = get_pending(args.url, args.key, p_mode, args.limit)
        print(f"Fetched {len(pending)} pending counters (mode={p_mode}) from {args.url}")
        if pending:
            run_moomoo(args.url, args.key, pending, args.opend_host, args.opend_port, max(0.55, args.delay), cs, args.dry_run)
        if args.mode == "auto":
            f_pending = get_pending(args.url, args.key, "fundamentals", min(args.limit, 250))
            print(f"Fetched {len(f_pending)} pending fundamentals from {args.url}")
            run_yahoo_fundamentals(args.url, args.key, f_pending, max(0.55, args.delay), min(cs, 10), args.dry_run)
        return

    if args.mode == "auto":
        p_pending = get_pending(args.url, args.key, "missing_ohlcv", args.limit)
        print(f"[AUTO 1/2] {len(p_pending)} pending prices/OHLCV from {args.url}")
        run_yahoo_prices(args.url, args.key, p_pending, args.delay, cs, args.dry_run)
        f_pending = get_pending(args.url, args.key, "fundamentals", min(args.limit, 400))
        print(f"[AUTO 2/2] {len(f_pending)} pending fundamentals from {args.url}")
        run_yahoo_fundamentals(args.url, args.key, f_pending, max(0.6, args.delay), min(cs, 8), args.dry_run)
    elif args.mode == "fundamentals":
        f_pending = get_pending(args.url, args.key, "fundamentals", args.limit)
        print(f"Fetched {len(f_pending)} pending fundamentals from {args.url}")
        run_yahoo_fundamentals(args.url, args.key, f_pending, max(0.6, args.delay), min(cs, 8), args.dry_run)
    else:
        p_pending = get_pending(args.url, args.key, args.mode, args.limit)
        print(f"Fetched {len(p_pending)} pending counters (mode={args.mode}) from {args.url}")
        run_yahoo_prices(args.url, args.key, p_pending, args.delay, cs, args.dry_run)


def main() -> None:
    p = argparse.ArgumentParser(description="Bursa Pulse Beta v3.0.6 Automated Local Sync Bridge")
    p.add_argument("--url", required=True, help="Railway app URL (e.g. https://your-app.up.railway.app)")
    p.add_argument("--key", required=True, help="Sync Key from Settings > Local Push Bridge")
    p.add_argument("--source", choices=["yahoo", "moomoo"], default="yahoo")
    p.add_argument("--mode", choices=["auto", "unpriced", "missing_ohlcv", "stale", "all", "fundamentals"], default="auto")
    p.add_argument("--limit", type=int, default=1200)
    p.add_argument("--chunk-size", type=int, default=20)
    p.add_argument("--delay", type=float, default=0.45)
    p.add_argument("--loop", type=int, default=0, help="If >0, repeat automatically every N seconds (e.g. 1800)")
    p.add_argument("--opend-host", default="127.0.0.1")
    p.add_argument("--opend-port", type=int, default=11111)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    while True:
        try:
            run_once(args)
        except KeyboardInterrupt:
            print("\nStopped.")
            return
        except Exception as e:
            print(f"ERROR during sync pass: {e}", file=sys.stderr)
            if args.loop <= 0:
                sys.exit(1)
        if args.loop <= 0:
            break
        print(f"Sleeping {args.loop}s before next automated pass...")
        time.sleep(max(60, args.loop))


if __name__ == "__main__":
    main()
