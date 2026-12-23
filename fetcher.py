"""Honest Yahoo Finance data fetcher, Bursa QR PDF red-flag extractor & CSV importer."""
from __future__ import annotations

import csv
import io
import json
import re
import time
from typing import Any

import config
import db
import risk_gate

try:
    import yfinance as yf
except Exception:
    yf = None

try:
    from pypdf import PdfReader
except Exception:
    PdfReader = None

MAX_REASONABLE_PRICE = 500.0


def _sanitize_price(val: Any) -> float | None:
    try:
        v = float(val)
    except Exception:
        return None
    if v != v or v <= 0 or v > MAX_REASONABLE_PRICE:
        return None
    return round(v, 3)


def _safe_float(val: Any) -> float | None:
    try:
        s = str(val or "").replace("%", "").replace("RM", "").replace("x", "").replace(",", "").strip()
        if not s or s.lower() in ("-", "—", "n/a", "nan", "none", "null"):
            return None
        v = float(s)
        return v if v == v else None
    except Exception:
        return None


def _to_bool(val: Any) -> bool:
    return str(val or "").strip().lower() in ("1", "true", "yes", "y", "s", "shariah", "syariah", "compliant")


def ticker_for_yahoo(stock: dict[str, Any]) -> str:
    """Yahoo Finance requires 4-digit Bursa Malaysia stock codes (e.g. 1155.KL)."""
    code = str(stock.get("code") or "").strip().upper()
    if code:
        return f"{code}.KL" if not code.endswith(".KL") else code
    tk = str(stock.get("ticker") or "").strip().upper()
    return f"{tk}.KL" if tk and not tk.endswith(".KL") else tk


def _calc_rsi(closes: list[float], period: int = 14) -> int | None:
    if len(closes) < period + 1:
        return None
    gains, losses = [], []
    for i in range(-period, 0):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
    if avg_loss == 0:
        return 100
    rs = avg_gain / avg_loss
    return int(round(100 - (100 / (1 + rs))))


def _calc_ema(closes: list[float], period: int) -> float | None:
    if len(closes) < period:
        return None
    k = 2.0 / (period + 1.0)
    ema = sum(closes[:period]) / period
    for p in closes[period:]:
        ema = p * k + ema * (1.0 - k)
    return round(ema, 3)


def _fmt_rm_big(val: Any) -> str:
    try:
        v = float(val)
    except Exception:
        return "—"
    if v != v or v == 0:
        return "—"
    sign = "-" if v < 0 else ""
    av = abs(v)
    if av >= 1e9:
        return f"{sign}RM{av/1e9:.2f}B"
    if av >= 1e6:
        return f"{sign}RM{av/1e6:.1f}M"
    return f"{sign}RM{av:,.0f}"


def _fmt_pct_val(val: Any) -> str:
    try:
        v = float(val)
    except Exception:
        return "—"
    if v != v:
        return "—"
    return f"{v*100:.1f}%"


def _median(vals: list[float]) -> float | None:
    clean = sorted(float(x) for x in vals if x is not None and x == x)
    if not clean:
        return None
    mid = len(clean) // 2
    return clean[mid] if len(clean) % 2 == 1 else (clean[mid - 1] + clean[mid]) / 2.0


def _df_row_vals(df: Any, candidates: list[str], limit: int = 4) -> list[float]:
    if df is None or getattr(df, "empty", True):
        return []
    idx_map = {str(k).strip().lower(): k for k in df.index}
    for name in candidates:
        key = idx_map.get(name.lower())
        if key is not None:
            out = []
            for v in list(df.loc[key])[:limit]:
                try:
                    fv = float(v)
                    if fv == fv:
                        out.append(fv)
                except Exception:
                    continue
            if out:
                return out
    return []


def route_sector_model(category: str, yf_sector: str = "", yf_industry: str = "", ticker: str = "") -> str:
    c = f"{category} {yf_sector} {yf_industry} {ticker}".lower()
    if "etf" in c or ticker.upper().startswith("FBMM"):
        return "ETF"
    if "reit" in c or "real estate investment" in c:
        return "REIT"
    if any(k in c for k in ("bank", "financial services", "finance", "insurance", "takaful")):
        return "BANK"
    if any(k in c for k in ("construction", "engineering", "infrastructure", "property", "real estate")):
        return "CONSTRUCTION"
    if any(k in c for k in ("tech", "semiconductor", "software", "electronic")):
        return "TECH"
    if any(k in c for k in ("utilities", "utility", "telco", "telecom", "communication")):
        return "UTILITIES_TELCO"
    if any(k in c for k in ("plantation", "energy", "oil", "gas", "palm", "commodity", "metal", "mining", "aluminium")):
        return "PLANTATION_ENERGY"
    if any(k in c for k in ("healthcare", "hospital", "medical", "pharma", "glove")):
        return "HEALTHCARE"
    if any(k in c for k in ("consumer", "retail", "food", "beverage", "manufacturing", "industrial")):
        return "CONSUMER_MFG"
    return "GENERAL"


def extract_history_metrics(hist: Any) -> dict[str, Any] | None:
    """Compute honest price, daily %, 52W high/low/drawdown, EMA20/EMA50, RSI14 & 20D ADTV (RM)."""
    try:
        if hist is None or getattr(hist, "empty", True) or "Close" not in hist:
            return None
        closes = [float(x) for x in hist["Close"].dropna().tolist() if float(x) > 0]
        if len(closes) < 2:
            return None
        last_p = _sanitize_price(closes[-1])
        prev_p = _sanitize_price(closes[-2])
        if last_p is None:
            return None
        chg_pct = round(((last_p - prev_p) / prev_p) * 100.0, 2) if prev_p else None

        high_52w = None
        low_52w = None
        if "High" in hist:
            hs = [float(x) for x in hist["High"].dropna().tolist() if float(x) > 0]
            if hs:
                high_52w = round(max(hs), 3)
        if "Low" in hist:
            ls = [float(x) for x in hist["Low"].dropna().tolist() if float(x) > 0]
            if ls:
                low_52w = round(min(ls), 3)
        if high_52w is None:
            high_52w = round(max(closes), 3)
        if low_52w is None:
            low_52w = round(min(closes), 3)

        # Positive percentage drop from 52W high (e.g. 45.2 means down 45.2%)
        dd_52w = round(max(0.0, ((high_52w - last_p) / high_52w) * 100.0), 2) if high_52w and high_52w > 0 else None

        adtv_rm = None
        if "Volume" in hist:
            tail = hist[["Close", "Volume"]].dropna().tail(20)
            dv_vals = []
            for _, row in tail.iterrows():
                c_val = float(row["Close"])
                v_val = float(row["Volume"])
                if c_val > 0 and v_val > 0:
                    dv_vals.append(c_val * v_val)
            if dv_vals:
                adtv_rm = round(sum(dv_vals) / len(dv_vals), 0)

        spark = [round(x, 3) for x in (closes[-12:] if len(closes) >= 12 else closes)]

        return {
            "price": last_p,
            "change_pct": chg_pct,
            "high_52w": high_52w,
            "low_52w": low_52w,
            "drawdown_52w_pct": dd_52w,
            "ema20": _calc_ema(closes, 20),
            "ema50": _calc_ema(closes, 50),
            "rsi14": _calc_rsi(closes, 14),
            "adtv_rm": adtv_rm,
            "spark": spark,
        }
    except Exception:
        return None


def _persist_price_metrics(ticker: str, metrics: dict[str, Any]) -> None:
    now = config.now_myt_str()
    with db.tx(immediate=True) as conn:
        conn.execute(
            """
            UPDATE stocks SET
                price = ?,
                change_pct = ?,
                high_52w = ?,
                low_52w = ?,
                drawdown_52w_pct = ?,
                ema20 = ?,
                ema50 = ?,
                rsi14 = ?,
                adtv_rm = ?,
                spark_json = ?,
                price_source = 'yahoo',
                price_updated_at = ?
            WHERE ticker = ?
            """,
            (
                metrics["price"],
                metrics["change_pct"],
                metrics["high_52w"],
                metrics["low_52w"],
                metrics["drawdown_52w_pct"],
                metrics["ema20"],
                metrics["ema50"],
                metrics["rsi14"],
                metrics["adtv_rm"],
                json.dumps(metrics["spark"]),
                now,
                ticker,
            ),
        )
        # Keep paper positions strictly marked to real Yahoo price (no Math.random ticks!)
        conn.execute(
            "UPDATE paper_positions SET curr_price = ?, updated_at = ? WHERE ticker = ?",
            (metrics["price"], now, ticker),
        )


def sync_single_quote(ticker: str) -> dict[str, Any]:
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    row = db.query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not row:
        return {"ok": False, "detail": f"Ticker {tk} not found."}
    if yf is None:
        return {"ok": False, "detail": "yfinance is not installed on server."}
    sym = ticker_for_yahoo(row)
    try:
        hist = yf.Ticker(sym).history(period="1y")
        metrics = extract_history_metrics(hist)
        if not metrics:
            return {"ok": False, "detail": f"No Yahoo 1y history returned for {sym}."}
        _persist_price_metrics(tk, metrics)
        return {"ok": True, "yahoo_symbol": sym, "metrics": metrics}
    except Exception as e:
        return {"ok": False, "detail": f"Yahoo error for {sym}: {str(e)[:120]}"}


def sync_klci_benchmark() -> dict[str, Any]:
    cur = db.get_setting("benchmark", {"symbol": "^KLSE", "name": "FBM KLCI", "price": None, "ret30d": None, "updated_at": None})
    if yf is None:
        return cur
    try:
        hist = yf.Ticker("^KLSE").history(period="3mo")
        if hist is not None and not getattr(hist, "empty", True) and "Close" in hist:
            closes = [float(x) for x in hist["Close"].dropna().tolist() if float(x) > 0]
            if len(closes) >= 22 and closes[-22] > 0:
                ret30 = round(((closes[-1] - closes[-22]) / closes[-22]) * 100.0, 2)
                cur = {
                    "symbol": "^KLSE",
                    "name": "FBM KLCI",
                    "price": round(closes[-1], 2),
                    "ret30d": ret30,
                    "updated_at": config.now_myt_str(),
                }
                db.set_setting("benchmark", cur)
            elif len(closes) >= 2 and closes[0] > 0:
                ret30 = round(((closes[-1] - closes[0]) / closes[0]) * 100.0, 2)
                cur = {
                    "symbol": "^KLSE",
                    "name": "FBM KLCI",
                    "price": round(closes[-1], 2),
                    "ret30d": ret30,
                    "updated_at": config.now_myt_str(),
                }
                db.set_setting("benchmark", cur)
    except Exception:
        pass
    return cur


def run_batch_price_sync(batch_size: int = 30) -> dict[str, Any]:
    state = db.get_setting("sync_state", {"running": False, "cursor": 0, "batch_end": 0, "updated": 0, "total": 0, "last_at": None, "last_error": None})
    stocks = db.query_all("SELECT * FROM stocks ORDER BY CASE WHEN price IS NULL THEN 0 ELSE 1 END, ticker ASC")
    total = len(stocks)
    if total == 0:
        state["running"] = False
        state["total"] = 0
        db.set_setting("sync_state", state)
        return state

    state["running"] = True
    state["total"] = total
    state["last_error"] = None
    db.set_setting("sync_state", state)

    updated = 0
    try:
        start = int(state.get("cursor") or 0) % total
        end = min(total, start + max(5, min(60, int(batch_size))))
        batch = stocks[start:end]

        if yf is not None and len(batch) > 1:
            sym_map = {ticker_for_yahoo(s): s for s in batch if ticker_for_yahoo(s)}
            syms = list(sym_map.keys())
            try:
                df = yf.download(
                    tickers=" ".join(syms),
                    period="1y",
                    group_by="ticker",
                    threads=True,
                    progress=False,
                    auto_adjust=False,
                )
                if df is not None and not getattr(df, "empty", True):
                    if hasattr(df.columns, "levels") and len(df.columns.levels) > 1:
                        lvl0 = set(df.columns.get_level_values(0))
                        for sym, st in sym_map.items():
                            if sym in lvl0:
                                m = extract_history_metrics(df[sym])
                                if m:
                                    _persist_price_metrics(st["ticker"], m)
                                    updated += 1
                    elif len(syms) == 1:
                        m = extract_history_metrics(df)
                        if m:
                            _persist_price_metrics(sym_map[syms[0]]["ticker"], m)
                            updated += 1
            except Exception as e:
                state["last_error"] = f"Batch download error: {str(e)[:120]}"

        # Per-ticker fallback only if batch got 0 updates (gentle delay for rate limits)
        if updated == 0 and yf is not None:
            for st in batch:
                res = sync_single_quote(st["ticker"])
                if res.get("ok"):
                    updated += 1
                time.sleep(0.25)

        sync_klci_benchmark()
        state["updated"] = updated
        state["batch_end"] = end
        state["cursor"] = 0 if end >= total else end
        state["last_at"] = config.now_myt_str()
    except Exception as e:
        state["last_error"] = str(e)[:180]
    finally:
        state["running"] = False
        db.set_setting("sync_state", state)
    return state


def fetch_fundamentals_yahoo(ticker: str) -> dict[str, Any] | None:
    """Fetch honest multi-year fundamentals from Yahoo Finance using 4-digit Bursa code first."""
    if yf is None:
        return None
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    stock = db.query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not stock:
        return None

    candidates: list[str] = []
    yf_code = ticker_for_yahoo(stock)
    if yf_code:
        candidates.append(yf_code)
    if tk not in candidates:
        candidates.append(tk)

    info: dict[str, Any] = {}
    inc = bs = cf = None
    used_sym = candidates[0]

    for sym in candidates:
        tkr = yf.Ticker(sym)
        try:
            ci = tkr.info or {}
            if not isinstance(ci, dict):
                ci = {}
        except Exception:
            ci = {}
        try:
            c_inc = tkr.income_stmt
        except Exception:
            c_inc = None
        try:
            c_bs = tkr.balance_sheet
        except Exception:
            c_bs = None
        try:
            c_cf = tkr.cashflow
        except Exception:
            c_cf = None

        has_fin = any(df is not None and not getattr(df, "empty", True) for df in (c_inc, c_bs, c_cf))
        has_info = bool(ci.get("longBusinessSummary") or ci.get("totalRevenue") or ci.get("returnOnEquity") or ci.get("marketCap"))
        if has_fin or has_info:
            info, inc, bs, cf, used_sym = ci, c_inc, c_bs, c_cf, sym
            break

    if not info and inc is None and bs is None and cf is None:
        return None

    summary = str(info.get("longBusinessSummary") or "").strip()
    if len(summary) > 520:
        summary = summary[:517].rsplit(" ", 1)[0] + "..."
    sector = str(info.get("sector") or "")
    industry = str(info.get("industry") or "")
    sector_model = route_sector_model(str(stock.get("category") or sector), sector, industry, tk)

    # Update stock valuation metrics from Yahoo info ONLY when real values exist (never fabricate FV!)
    pe_real = _safe_float(info.get("trailingPE") or info.get("forwardPE"))
    pb_real = _safe_float(info.get("priceToBook"))
    dy_raw = _safe_float(info.get("dividendYield"))
    dy_pct = None
    if dy_raw is not None and dy_raw > 0:
        # yfinance dividendYield can be either fraction (0.05) or pct (5.0) depending on endpoint
        dy_pct = round(dy_raw * 100.0, 2) if dy_raw <= 0.35 else round(dy_raw, 2)

    # Only adopt Yahoo consensus Fair Value band when >= 2 analysts exist and current FV isn't manual CSV
    cur_fv_src = str(stock.get("fair_value_source") or "none")
    new_fl = stock.get("fair_low")
    new_fh = stock.get("fair_high")
    new_fv_src = cur_fv_src
    if cur_fv_src != "csv_manual":
        n_op = int(info.get("numberOfAnalystOpinions") or 0)
        tl = _sanitize_price(info.get("targetLowPrice"))
        th = _sanitize_price(info.get("targetHighPrice"))
        if n_op >= 2 and tl and th and th >= tl:
            new_fl, new_fh, new_fv_src = tl, th, "yahoo_consensus"

    # Multi-year arrays
    ebit_vals = _df_row_vals(inc, ["EBIT", "Operating Income", "Total Operating Income As Reported"], 4)
    tax_vals = _df_row_vals(inc, ["Tax Provision"], 4)
    pretax_vals = _df_row_vals(inc, ["Pretax Income"], 4)
    int_vals = _df_row_vals(inc, ["Interest Expense", "Interest Expense Non Operating"], 4)
    ni_vals = _df_row_vals(inc, ["Net Income", "Net Income Common Stockholders"], 4)
    rev_vals = _df_row_vals(inc, ["Total Revenue", "Operating Revenue"], 4)

    debt_vals = _df_row_vals(bs, ["Total Debt"], 4)
    eq_vals = _df_row_vals(bs, ["Stockholders Equity", "Total Equity Gross Minority Interest", "Common Stock Equity"], 4)
    cash_vals = _df_row_vals(bs, ["Cash And Cash Equivalents", "Cash Cash Equivalents And Short Term Investments"], 4)
    assets_vals = _df_row_vals(bs, ["Total Assets"], 4)
    rec_vals = _df_row_vals(bs, ["Accounts Receivable", "Receivables", "Net Receivables"], 4)

    cfo_vals = _df_row_vals(cf, ["Operating Cash Flow", "Cash Flow From Continuing Operating Activities"], 4)
    capex_vals = _df_row_vals(cf, ["Capital Expenditure"], 4)

    roics: list[float] = []
    for i in range(min(len(ebit_vals), len(eq_vals))):
        eq = eq_vals[i]
        debt = debt_vals[i] if i < len(debt_vals) else 0.0
        cash = cash_vals[i] if i < len(cash_vals) else 0.0
        inv_cap = (debt + eq - cash) if (debt + eq - cash) > 0 else eq
        if inv_cap > 0:
            tax_rate = 0.24
            if i < len(tax_vals) and i < len(pretax_vals) and pretax_vals[i] > 0:
                tax_rate = max(0.0, min(0.35, tax_vals[i] / pretax_vals[i]))
            roics.append((ebit_vals[i] * (1.0 - tax_rate)) / inv_cap)
    roic_med = _median(roics)

    cfo_tot = sum(cfo_vals) if cfo_vals else _safe_float(info.get("operatingCashflow"))
    ni_tot = sum(ni_vals) if ni_vals else _safe_float(info.get("netIncomeToCommon"))
    cfo_to_ni = (float(cfo_tot) / float(ni_tot)) if (cfo_tot is not None and ni_tot is not None and float(ni_tot) > 0) else None

    fcf_num = None
    if cfo_vals and capex_vals:
        fcf_num = cfo_vals[0] - abs(capex_vals[0])
    elif info.get("freeCashflow") is not None:
        fcf_num = _safe_float(info.get("freeCashflow"))

    ic_num = None
    stress_ok = None
    if ebit_vals and int_vals and abs(int_vals[0]) > 0:
        ic_num = ebit_vals[0] / abs(int_vals[0])
        stress_ok = (ebit_vals[0] * 0.70) >= abs(int_vals[0])

    op_margin = _safe_float(info.get("operatingMargins"))
    if op_margin is None and ebit_vals and rev_vals and rev_vals[0] > 0:
        op_margin = ebit_vals[0] / rev_vals[0]
    pm_num = _safe_float(info.get("profitMargins"))
    roe_num = _safe_float(info.get("returnOnEquity"))
    gearing = (debt_vals[0] / assets_vals[0]) if (debt_vals and assets_vals and assets_vals[0] > 0) else None

    rec_growth = ((rec_vals[0] - rec_vals[1]) / abs(rec_vals[1])) if (len(rec_vals) >= 2 and abs(rec_vals[1]) > 0) else None
    rev_yoy = ((rev_vals[0] - rev_vals[1]) / abs(rev_vals[1])) if (len(rev_vals) >= 2 and abs(rev_vals[1]) > 0) else _safe_float(info.get("revenueGrowth"))
    rec_alert = bool(rec_growth is not None and rev_yoy is not None and rec_growth > max(0.15, float(rev_yoy) + 0.15))

    rev = _safe_float(info.get("totalRevenue")) or (rev_vals[0] if rev_vals else None)
    ni = _safe_float(info.get("netIncomeToCommon")) or (ni_vals[0] if ni_vals else None)
    ocf = _safe_float(info.get("operatingCashflow")) or (cfo_vals[0] if cfo_vals else None)
    mcap = _safe_float(info.get("marketCap"))
    now = config.now_myt_str()

    raw = {
        "marketCap": _fmt_rm_big(mcap),
        "revenue": _fmt_rm_big(rev),
        "revenueGrowth": _fmt_pct_val(rev_yoy) if rev_yoy is not None else "—",
        "revGrowthNum": rev_yoy,
        "netIncome": _fmt_rm_big(ni),
        "profitMargin": _fmt_pct_val(pm_num) if pm_num is not None else "—",
        "profitMarginNum": pm_num,
        "opMargin": _fmt_pct_val(op_margin) if op_margin is not None else "—",
        "opMarginNum": op_margin,
        "roe": _fmt_pct_val(roe_num) if roe_num is not None else "—",
        "roeNum": roe_num,
        "gearing": _fmt_pct_val(gearing) if gearing is not None else "—",
        "gearingNum": gearing,
        "operatingCashflow": _fmt_rm_big(ocf),
        "roicMedian": f"{roic_med*100:.1f}% ({len(roics)}Y)" if roic_med is not None else "—",
        "roicMedianNum": round(roic_med, 4) if roic_med is not None else None,
        "roicYears": len(roics),
        "cfoTotal": _fmt_rm_big(cfo_tot),
        "cfoTotalNum": cfo_tot,
        "niTotal": _fmt_rm_big(ni_tot),
        "niTotalNum": ni_tot,
        "cfoToNi": f"{cfo_to_ni:.2f}x" if cfo_to_ni is not None else ("Neg NI" if (ni_tot is not None and ni_tot <= 0) else "—"),
        "cfoToNiNum": round(cfo_to_ni, 3) if cfo_to_ni is not None else None,
        "fcf": _fmt_rm_big(fcf_num),
        "fcfNum": fcf_num,
        "interestCoverage": f"{ic_num:.1f}x" if ic_num is not None else "—",
        "interestCoverageNum": round(ic_num, 2) if ic_num is not None else None,
        "stress30Pass": stress_ok,
        "receivablesGrowth": _fmt_pct_val(rec_growth) if rec_growth is not None else "—",
        "receivablesAlert": rec_alert,
        "cash": _fmt_rm_big(cash_vals[0]) if cash_vals else "—",
    }

    with db.tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO fundamentals (ticker, yahoo_symbol, sector_model, sector, industry, summary, raw_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(ticker) DO UPDATE SET
                yahoo_symbol = excluded.yahoo_symbol,
                sector_model = excluded.sector_model,
                sector = excluded.sector,
                industry = excluded.industry,
                summary = excluded.summary,
                raw_json = excluded.raw_json,
                updated_at = excluded.updated_at
            """,
            (tk, used_sym, sector_model, sector, industry, summary, json.dumps(raw), now),
        )
        style_grp = db._infer_style_meta(str(stock.get("category") or ""), tk, dy_pct, pe_real)
        conn.execute(
            """
            UPDATE stocks SET
                pe = COALESCE(?, pe),
                pb = COALESCE(?, pb),
                div_yield_pct = COALESCE(?, div_yield_pct),
                fair_low = ?,
                fair_high = ?,
                fair_value_source = ?,
                style_group = ?
            WHERE ticker = ?
            """,
            (pe_real, pb_real, dy_pct, new_fl, new_fh, new_fv_src, style_grp, tk),
        )

    return {
        "ticker": tk,
        "yahoo_symbol": used_sym,
        "sector_model": sector_model,
        "sector": sector,
        "industry": industry,
        "summary": summary,
        "raw": raw,
        "updated_at": now,
    }


def extract_qr_pdf_metrics(pdf_bytes: bytes, filename: str = "qr.pdf") -> dict[str, Any]:
    """Extract positive operational footnotes AND critical distress red flags from raw Bursa QR PDF."""
    if PdfReader is None:
        return {"ok": False, "detail": "pypdf is not installed on server."}
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
        pages_text = []
        max_pages = min(len(reader.pages), 25)
        for pg in reader.pages[:max_pages]:
            try:
                t = pg.extract_text() or ""
                if t:
                    pages_text.append(t)
            except Exception:
                continue
        compact = " ".join("\n".join(pages_text).split())
        if not compact:
            return {"ok": False, "detail": "PDF contains no selectable text (scanned image PDF)."}

        def _find_snippet(patterns: list[str]) -> str:
            for pat in patterns:
                m = re.search(pat, compact, flags=re.I)
                if m:
                    s_idx = max(0, m.start() - 10)
                    e_idx = min(len(compact), m.end() + 75)
                    return compact[s_idx:e_idx].strip()
            return "—"

        red_flags = risk_gate.scan_qr_red_flags(compact)
        extract = {
            "orderBook": _find_snippet([
                r"(?:outstanding|total|unbilled)\s+(?:order\s*book|orderbook|sales)\s*(?:of|stood\s+at|was|is|:)?\s*(?:RM|MYR)?\s*[\d,\.]+\s*(?:billion|million|bil|mil|bn|mn|b|m)?",
                r"order\s*book[^\.]{0,60}(?:RM|MYR)\s*[\d,\.]+",
            ]),
            "dividend": _find_snippet([
                r"(?:interim|final|special|single[- ]tier)\s+dividend\s+of\s+(?:RM)?\s*[\d\.]+\s*(?:sen|cent|per\s+share)",
                r"dividend\s+per\s+share[^\.]{0,45}[\d\.]+\s*(?:sen|RM)?",
            ]),
            "borrowings": _find_snippet([
                r"(?:total\s+borrowings|loans\s+and\s+borrowings|group\s+borrowings)[^\.]{0,60}[\d,\.]+",
            ]),
            "receivables": _find_snippet([
                r"(?:trade\s+receivables|contract\s+assets)[^\.]{0,60}[\d,\.]+",
            ]),
            "outlook": _find_snippet([
                r"(?:prospects|outlook|moving\s+forward|barring\s+unforeseen\s+circumstances)[^\.]{0,95}\.",
            ]),
        }
        return {
            "ok": True,
            "filename": filename,
            "pagesRead": max_pages,
            "totalPages": len(reader.pages),
            "extract": extract,
            "redFlags": red_flags,
            "uploadedAt": config.now_myt_str(),
        }
    except Exception as e:
        return {"ok": False, "detail": f"PDF parse error: {str(e)[:120]}"}


def refresh_live_news(tickers: list[str] | None = None, limit_tickers: int = 8) -> dict[str, Any]:
    """Fetch real ticker headlines from Yahoo Finance (no fake/hardcoded articles ever)."""
    if yf is None:
        return {"ok": False, "count": 0, "detail": "yfinance not available."}
    rows = (
        db.query_all("SELECT ticker, code FROM stocks WHERE price IS NOT NULL ORDER BY ticker LIMIT ?", (limit_tickers,))
        if not tickers
        else db.query_all(
            f"SELECT ticker, code FROM stocks WHERE ticker IN ({','.join('?' for _ in tickers)})",
            tuple(t.upper() for t in tickers),
        )
    )
    fetched = 0
    now = config.now_myt_str()
    with db.tx(immediate=True) as conn:
        for r in rows:
            sym = ticker_for_yahoo(r)
            try:
                news_list = yf.Ticker(sym).news or []
            except Exception:
                continue
            for item in news_list[:4]:
                content = item.get("content") if isinstance(item.get("content"), dict) else item
                title = str(content.get("title") or "").strip()
                link = str(
                    (content.get("canonicalUrl") or {}).get("url")
                    if isinstance(content.get("canonicalUrl"), dict)
                    else content.get("link") or ""
                ).strip()
                pub = str(
                    (content.get("provider") or {}).get("displayName")
                    if isinstance(content.get("provider"), dict)
                    else content.get("publisher") or ""
                ).strip()
                pub_at = str(content.get("pubDate") or content.get("providerPublishTime") or "")
                nid = str(item.get("id") or item.get("uuid") or f"{r['ticker']}:{title[:40]}")
                if not title:
                    continue
                conn.execute(
                    """
                    INSERT OR REPLACE INTO news_cache (id, ticker, title, publisher, link, published_at, fetched_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (nid, r["ticker"], title, pub, link, pub_at, now),
                )
                fetched += 1
    return {"ok": True, "count": fetched, "fetched_at": now}


def import_csv_text(raw: str, replace_universe: bool = False) -> dict[str, Any]:
    """
    Import Bursa stock metadata CSV (and optional manual Fair Value / Shariah / ratios).
    NEVER fabricates Fair Value bands or prices; preserves live Yahoo quotes when merging.
    """
    reader = csv.DictReader(io.StringIO(raw))
    parsed: list[dict[str, Any]] = []
    for r in reader:
        rl = {(k or "").strip().lower(): (v or "").strip() for k, v in r.items() if k}
        sym = (
            rl.get("ticker") or rl.get("sym") or rl.get("symbol")
            or rl.get("short_name") or rl.get("stock") or ""
        ).upper().strip()
        if not sym:
            continue
        if not sym.endswith(".KL"):
            sym = f"{sym}.KL"
        code = (rl.get("code") or rl.get("stock_code") or rl.get("stock code") or "").strip()
        if code.isdigit() and len(code) < 4:
            code = code.zfill(4)
        name = (rl.get("name") or rl.get("company") or rl.get("company_name") or sym.replace(".KL", "")).strip()
        cat = (rl.get("sector") or rl.get("category") or rl.get("board") or "Main").strip()
        sh = _to_bool(rl.get("shariah") or rl.get("syariah") or rl.get("is_shariah") or "")

        fv = _safe_float(rl.get("fv") or rl.get("fair_value") or rl.get("fair value"))
        lo = _safe_float(rl.get("fairlow") or rl.get("fair_low"))
        hi = _safe_float(rl.get("fairhigh") or rl.get("fair_high"))
        if lo and hi and lo > 0 and hi >= lo:
            fl, fh, fv_src = round(lo, 3), round(hi, 3), "csv_manual"
        elif fv and fv > 0:
            fl, fh, fv_src = round(fv * 0.92, 3), round(fv * 1.08, 3), "csv_manual"
        else:
            fl, fh, fv_src = None, None, "none"

        pe = _safe_float(rl.get("pe") or rl.get("p/e") or rl.get("per"))
        pb = _safe_float(rl.get("pb") or rl.get("p/b") or rl.get("pbr"))
        dy = _safe_float(rl.get("yield") or rl.get("dy") or rl.get("dividend_yield_pct") or rl.get("dividend_yield"))
        bg, fg = config.SECTOR_COLORS.get(cat, ("#334155", "#FFFFFF"))
        style_grp = (rl.get("style_group") or rl.get("stylegroup") or "").strip() or db._infer_style_meta(cat, sym, dy, pe)
        parsed.append({
            "ticker": sym, "code": code, "name": name, "category": cat,
            "style_group": style_grp, "shariah": 1 if sh else 0,
            "domain": (rl.get("domain") or "").strip(),
            "logo": sym.replace(".KL", "")[:2], "bg": bg, "fg": fg,
            "pe": pe, "pb": pb, "div_yield_pct": dy,
            "fair_low": fl, "fair_high": fh, "fair_value_source": fv_src,
            "note": (rl.get("note") or "").strip(),
        })

    if not parsed:
        return {"ok": False, "detail": "CSV is empty or missing ticker/symbol column."}

    with db.tx(immediate=True) as conn:
        if replace_universe:
            conn.execute("DELETE FROM stocks")
        for row in parsed:
            conn.execute(
                """
                INSERT INTO stocks (
                    ticker, code, name, category, style_group, shariah, domain, logo, bg, fg,
                    pe, pb, div_yield_pct, fair_low, fair_high, fair_value_source, meta_source, note
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'csv', ?)
                ON CONFLICT(ticker) DO UPDATE SET
                    code = CASE WHEN excluded.code != '' THEN excluded.code ELSE stocks.code END,
                    name = excluded.name,
                    category = excluded.category,
                    style_group = excluded.style_group,
                    shariah = excluded.shariah,
                    domain = CASE WHEN excluded.domain != '' THEN excluded.domain ELSE stocks.domain END,
                    pe = COALESCE(excluded.pe, stocks.pe),
                    pb = COALESCE(excluded.pb, stocks.pb),
                    div_yield_pct = COALESCE(excluded.div_yield_pct, stocks.div_yield_pct),
                    fair_low = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_low ELSE stocks.fair_low END,
                    fair_high = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN excluded.fair_high ELSE stocks.fair_high END,
                    fair_value_source = CASE WHEN excluded.fair_value_source = 'csv_manual' THEN 'csv_manual' ELSE stocks.fair_value_source END,
                    meta_source = 'csv',
                    note = CASE WHEN excluded.note != '' THEN excluded.note ELSE stocks.note END
                """,
                (
                    row["ticker"], row["code"], row["name"], row["category"], row["style_group"],
                    row["shariah"], row["domain"], row["logo"], row["bg"], row["fg"],
                    row["pe"], row["pb"], row["div_yield_pct"], row["fair_low"], row["fair_high"],
                    row["fair_value_source"], row["note"],
                ),
            )
    return {"ok": True, "count": len(parsed), "mode": "replace" if replace_universe else "merge"}
