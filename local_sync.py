#!/usr/bin/env python3
"""
Bursa Pulse v3.0.4 — Local Sync Bridge (runs on your own PC/laptop).
Bypasses Railway shared-IP Yahoo blocks (429/403) using either:
  1) --source yahoo   (Malaysian residential IP, pure Python stdlib — ZERO pip install!)
  2) --source moomoo  (Local Moomoo OpenD TCP 127.0.0.1:11111 via `pip install moomoo-api`)

Examples:
  python local_sync.py --url https://your-app.up.railway.app --key YOUR_KEY --source yahoo
  python local_sync.py --url https://your-app.up.railway.app --key YOUR_KEY --source moomoo
  python local_sync.py --url https://your-app.up.railway.app --key YOUR_KEY --source yahoo --mode missing_ohlcv
"""
from __future__ import annotations

import argparse
import datetime as dt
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


def http_json(url: str, method: str = "GET", headers: dict | None = None, payload: dict | None = None, timeout: int = 20) -> dict:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    hdrs = {"Accept": "application/json", "User-Agent": YAHOO_UA}
    if payload is not None:
        hdrs["Content-Type"] = "application/json"
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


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
            print("  [429] Yahoo rate-limit hit locally, sleeping 20s...")
            time.sleep(20)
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
        timeout=30,
    )


def run_yahoo(base_url: str, key: str, pending: list[dict], delay: float, chunk_size: int, dry_run: bool) -> None:
    bm_raw = fetch_yahoo_chart("^KLSE", range_str="3mo", host_idx=0)
    bm_payload = {"closes": bm_raw["closes"]} if bm_raw and bm_raw.get("closes") else None

    buf: list[dict] = []
    total_ok = 0
    for i, it in enumerate(pending, 1):
        sym = it.get("yahoo_symbol") or it["ticker"]
        chart = fetch_yahoo_chart(sym, range_str="1y", host_idx=i)
        if chart:
            buf.append({"ticker": it["ticker"], "code": it.get("code", ""), **chart})
            total_ok += 1
            print(f"[{i}/{len(pending)}] OK {sym}")
        else:
            print(f"[{i}/{len(pending)}] SKIP {sym}")

        if len(buf) >= chunk_size or (i == len(pending) and buf):
            if dry_run:
                print(f"  [DRY-RUN] Would push {len(buf)} items")
            else:
                res = push_chunk(base_url, key, buf, "local_yahoo", bm_payload if bm_payload else None)
                bm_payload = None
                q = res.get("queue") or {}
                print(f"  -> PUSHED {res.get('updated', 0)} (priced: {q.get('priced_count')}/{q.get('total')}, OHLCV: {q.get('ohlcv_count')})")
            buf = []
        time.sleep(max(0.05, delay))
    print(f"Done (Yahoo Local). Fetched {total_ok}/{len(pending)}.")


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
        ret_bm, df_bm, _ = ctx.request_history_kline("MY.800000", start=(end_d - dt.timedelta(days=95)).strftime("%Y-%m-%d"), end=end_s, ktype=KLType.K_DAY, autype=AuType.QFQ, max_count=80)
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
            time.sleep(max(0.52, delay))  # stay safely under ~60 req / 30s OpenD quota
        print(f"Done (Moomoo OpenD). Fetched {total_ok}/{len(pending)}.")
    finally:
        ctx.close()


def main() -> None:
    p = argparse.ArgumentParser(description="Bursa Pulse v3.0.4 Local Sync Bridge")
    p.add_argument("--url", required=True, help="Railway app URL (e.g. https://your-app.up.railway.app)")
    p.add_argument("--key", required=True, help="Sync Key from Settings > Local Push Bridge")
    p.add_argument("--source", choices=["yahoo", "moomoo"], default="yahoo")
    p.add_argument("--mode", choices=["unpriced", "missing_ohlcv", "stale", "all"], default="missing_ohlcv")
    p.add_argument("--limit", type=int, default=1200)
    p.add_argument("--chunk-size", type=int, default=20)
    p.add_argument("--delay", type=float, default=0.35)
    p.add_argument("--opend-host", default="127.0.0.1")
    p.add_argument("--opend-port", type=int, default=11111)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    url = f"{args.url.rstrip('/')}/api/sync/pending?mode={args.mode}&limit={args.limit}"
    resp = http_json(url, headers={"X-Sync-Key": args.key}, timeout=20)
    pending = resp.get("items") or []
    print(f"Fetched {len(pending)} pending counters (mode={args.mode}) from {args.url}")
    if not pending:
        print("Nothing pending!")
        return

    if args.source == "yahoo":
        run_yahoo(args.url, args.key, pending, args.delay, max(1, min(50, args.chunk_size)), args.dry_run)
    else:
        run_moomoo(args.url, args.key, pending, args.opend_host, args.opend_port, max(0.55, args.delay), max(1, min(50, args.chunk_size)), args.dry_run)


if __name__ == "__main__":
    main()
