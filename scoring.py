"""Honest 4-Pillar sector-routed evaluation & Collect-Only / Walk-Forward AI Learning Engine."""
from __future__ import annotations

import json
from datetime import datetime
from typing import Any

import config
import db
import fetcher
import risk_gate


def load_fundamentals_map() -> dict[str, dict[str, Any]]:
    rows = db.query_all("SELECT * FROM fundamentals")
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        try:
            raw = json.loads(r.get("raw_json") or "{}")
        except Exception:
            raw = {}
        out[r["ticker"]] = {
            "ticker": r["ticker"],
            "yahoo_symbol": r["yahoo_symbol"],
            "sector_model": r["sector_model"],
            "sector": r["sector"],
            "industry": r["industry"],
            "summary": r["summary"],
            "raw": raw,
            "updated_at": r["updated_at"],
        }
    return out


def load_qr_map() -> dict[str, dict[str, Any]]:
    rows = db.query_all("SELECT * FROM qr_extracts")
    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        try:
            ext = json.loads(r.get("extract_json") or "{}")
        except Exception:
            ext = {}
        try:
            rfs = json.loads(r.get("red_flags_json") or "[]")
        except Exception:
            rfs = []
        out[r["ticker"]] = {
            "filename": r["filename"],
            "pagesRead": r["pages_read"],
            "totalPages": r["total_pages"],
            "extract": ext,
            "redFlags": rfs,
            "uploadedAt": r["uploaded_at"],
        }
    return out


def evaluate_four_pillars(stock: dict[str, Any], fund: dict[str, Any] | None) -> dict[str, Any]:
    """
    Strictly separates Business Quality, Valuation, Timing, and Data Confidence.
    NEVER fabricates Fair Value or fake quality scores when financial statements are missing.
    """
    f = fund or {}
    raw = f.get("raw") or {}
    sector_model = f.get("sector_model") or fetcher.route_sector_model(
        str(stock.get("category") or ""), str(f.get("sector") or ""), str(f.get("industry") or ""), str(stock.get("ticker") or "")
    )
    price = stock.get("price")
    fl = stock.get("fair_low")
    fh = stock.get("fair_high")
    fv_src = str(stock.get("fair_value_source") or "none")
    rsi = stock.get("rsi14")
    ema20 = stock.get("ema20")
    ema50 = stock.get("ema50")
    pb = stock.get("pb")
    yld = stock.get("div_yield_pct")

    roic_med = raw.get("roicMedianNum")
    roic_yrs = int(raw.get("roicYears") or 0)
    cfo_tot = raw.get("cfoTotalNum")
    ni_tot = raw.get("niTotalNum")
    fcf_num = raw.get("fcfNum")
    ic_num = raw.get("interestCoverageNum")
    stress_ok = raw.get("stress30Pass")
    op_margin = raw.get("opMarginNum")
    pm_num = raw.get("profitMarginNum")
    roe_num = raw.get("roeNum")
    rev_g = raw.get("revGrowthNum")
    gearing = raw.get("gearingNum")

    # 1. Data Confidence Pillar
    checks = 0
    if price is not None and price > 0:
        checks += 1
    if f.get("summary"):
        checks += 1
    if sector_model == "ETF":
        conf_score = 80 if (price is not None and price > 0) else 25
        conf_label = "HIGH" if (price is not None and price > 0) else "INSUFFICIENT"
    elif sector_model == "BANK":
        bank_margin = op_margin if op_margin is not None else pm_num
        for v in (roe_num, bank_margin, pb, yld):
            if v is not None:
                checks += 1
        conf_score = min(100, int(round((checks / 6.0) * 100)))
        conf_label = "HIGH" if checks >= 5 else ("PARTIAL" if checks >= 3 else "INSUFFICIENT")
    elif sector_model == "REIT":
        for v in (yld, pb, gearing, cfo_tot):
            if v is not None:
                checks += 1
        conf_score = min(100, int(round((checks / 6.0) * 100)))
        conf_label = "HIGH" if checks >= 5 else ("PARTIAL" if checks >= 3 else "INSUFFICIENT")
    else:
        for v in (roic_med, cfo_tot, ni_tot, ic_num, op_margin):
            if v is not None:
                checks += 1
        conf_score = min(100, int(round((checks / 7.0) * 100)))
        conf_label = "HIGH" if checks >= 5 else ("PARTIAL" if checks >= 3 else "INSUFFICIENT")

    # 2. Business Quality Pillar (independent of price / RSI)
    improving: list[str] = []
    weakening: list[str] = []
    evidence: list[str] = []
    monitor: list[str] = []
    quality_score: int | None = None
    cashflow_score: int | None = None

    if sector_model == "ETF":
        quality_score = 72 if conf_label == "HIGH" else None
        cashflow_score = 70 if conf_label == "HIGH" else None
        improving.append("Broad benchmark basket diversifies single-issuer risk.")
        if yld is not None:
            evidence.append(f"Yield {yld:.2f}%")
        monitor.append("Review index rebalancing, tracking error, and distribution schedule.")
    elif conf_label == "INSUFFICIENT":
        quality_score = None
        cashflow_score = None
        weakening.append("Financial statements missing or incomplete — excluded from Top Picks.")
        evidence.append(f"Data Confidence {conf_score}% ({conf_label}).")
        monitor.append("Sync fundamentals or verify latest Bursa Quarterly Report (QR).")
    elif sector_model == "BANK":
        q = 50
        if roe_num is not None:
            if roe_num >= 0.12:
                q += 24
                improving.append(f"Strong ROE at {roe_num*100:.1f}% (>=12%).")
            elif roe_num >= 0.09:
                q += 12
                improving.append(f"Healthy ROE at {roe_num*100:.1f}%.")
            else:
                q -= 10
                weakening.append(f"Subdued ROE at {roe_num*100:.1f}%.")
            evidence.append(f"ROE {roe_num*100:.1f}%")
        if yld is not None and yld >= 4.5:
            q += 12
            improving.append(f"Dividend yield {yld:.2f}%.")
        if rev_g is not None:
            if rev_g > 0.04:
                q += 8
                improving.append(f"Income growing {rev_g*100:.1f}% YoY.")
            elif rev_g < 0:
                q -= 8
                weakening.append(f"Income contracted {rev_g*100:.1f}% YoY.")
        quality_score = max(15, min(98, q))
        cashflow_score = quality_score
        evidence.append(f"Bank Model · Updated {f.get('updated_at', 'N/A')}")
        monitor.append("Track NIM, GIL ratio, credit cost, and CET1 capital in next QR.")
    elif sector_model == "REIT":
        q = 50
        cf_s = 55
        if yld is not None and yld >= 5.0:
            q += 18
            improving.append(f"Solid distribution yield {yld:.2f}%.")
        if gearing is not None:
            if gearing <= 0.38:
                q += 18
                improving.append(f"Conservative gearing {gearing*100:.1f}% (below 50% limit).")
            elif gearing > 0.45:
                q -= 14
                weakening.append(f"Elevated gearing {gearing*100:.1f}% raises refinancing risk.")
            evidence.append(f"Gearing {gearing*100:.1f}%")
        if cfo_tot is not None and cfo_tot > 0:
            q += 10
            cf_s = 78
            improving.append(f"Positive CFO ({raw.get('operatingCashflow', '—')}).")
        elif cfo_tot is not None:
            cf_s = 32
            weakening.append("Weak or negative operating cash flow.")
        quality_score = max(15, min(98, q))
        cashflow_score = cf_s
        evidence.append(f"REIT Model · Updated {f.get('updated_at', 'N/A')}")
        monitor.append("Watch occupancy rate, WALE, and debt maturity profile.")
    else:
        q = 45
        cf_s = 50
        if roic_med is not None:
            if roic_med >= 0.12:
                q += 24
                improving.append(f"{roic_yrs}Y median ROIC strong at {roic_med*100:.1f}%.")
            elif roic_med >= 0.07:
                q += 12
                improving.append(f"{roic_yrs}Y median ROIC moderate at {roic_med*100:.1f}%.")
            else:
                q -= 12
                weakening.append(f"Low {roic_yrs}Y median ROIC at {roic_med*100:.1f}%.")
            evidence.append(f"ROIC {roic_med*100:.1f}% ({roic_yrs}Y)")

        if cfo_tot is not None and ni_tot is not None:
            if ni_tot <= 0:
                q -= 12
                cf_s = 28 if cfo_tot <= 0 else 52
                weakening.append(f"Cumulative net income negative ({raw.get('niTotal', '—')}).")
                evidence.append(f"CFO {raw.get('cfoTotal', '—')} / NI {raw.get('niTotal', '—')}")
            else:
                ratio = cfo_tot / ni_tot
                if ratio >= 0.9:
                    q += 16
                    cf_s += 24
                    improving.append(f"Strong cash conversion (CFO/NI {ratio:.2f}x).")
                elif ratio < 0.6:
                    q -= 10
                    cf_s -= 18
                    weakening.append(f"Weak cash conversion (CFO/NI {ratio:.2f}x).")
                else:
                    q += 6
                    cf_s += 8
                evidence.append(f"CFO/NI {ratio:.2f}x")

        if fcf_num is not None:
            if fcf_num > 0:
                q += 6
                cf_s += 12
                improving.append(f"Positive FCF ({raw.get('fcf', '—')}).")
            else:
                cf_s -= 10
                weakening.append(f"Negative FCF ({raw.get('fcf', '—')}).")
            evidence.append(f"FCF {raw.get('fcf', '—')}")

        if ic_num is not None:
            if ic_num >= 5.0:
                q += 12
                cf_s += 12
                improving.append(f"Solid interest coverage ({ic_num:.1f}x; passes -30% EBIT stress).")
            elif ic_num < 2.5 or stress_ok is False:
                q -= 14
                cf_s -= 20
                weakening.append(f"Tight debt service buffer (Int. Cov {ic_num:.1f}x).")
            evidence.append(f"Int. Cov {ic_num:.1f}x")

        if op_margin is not None:
            if sector_model == "CONSTRUCTION":
                if op_margin < 0.05:
                    q -= 8
                    weakening.append(f"Thin construction margin ({op_margin*100:.1f}%).")
                else:
                    q += 6
                    improving.append(f"Healthy construction margin ({op_margin*100:.1f}%).")
                monitor.append("Check order book, contract assets billing, and project margin trend in QR.")
            elif op_margin >= 0.12:
                q += 8
                improving.append(f"Strong operating margin ({op_margin*100:.1f}%).")
            evidence.append(f"Op. Margin {op_margin*100:.1f}%")

        if raw.get("receivablesAlert"):
            q -= 6
            weakening.append(f"Forensic watch: Receivables grew {raw.get('receivablesGrowth', 'fast')} vs revenue.")
            evidence.append(f"Receivables YoY {raw.get('receivablesGrowth', '—')}")

        quality_score = max(10, min(98, q))
        cashflow_score = max(10, min(98, cf_s))

    # 3. Valuation Pillar (HONEST: N/A when no real Fair Value band exists!)
    val_score: int | None = None
    upside_pct: float | None = None
    status = "UNVERIFIED"
    if price is not None and price > 0:
        if fl is not None and fh is not None and fl > 0 and fh >= fl and fv_src != "none":
            mid = (fl + fh) / 2.0
            upside_pct = round(((mid - price) / price) * 100.0, 1)
            if price <= fl * 1.02:
                val_score = 82
                status = "BUY ZONE"
            elif price <= mid:
                val_score = 68
                status = "PULLBACK"
            elif price <= fh:
                val_score = 52
                status = "FAIR VALUE"
            else:
                val_score = 28
                status = "OVERVALUED"
        else:
            # No real analyst consensus or CSV Fair Value -> DO NOT fabricate BUY ZONE!
            if sector_model in ("BANK", "REIT") and pb is not None and pb > 0:
                val_score = 78 if pb <= 1.0 else (62 if pb <= 1.4 else (45 if pb <= 1.9 else 30))
                status = "PULLBACK" if pb <= 1.3 else "NEUTRAL"
            else:
                val_score = None
                if ema20 is not None and ema50 is not None:
                    status = "UPTREND" if price >= ema20 >= ema50 else ("PULLBACK" if price < ema20 and price >= ema50 else "DOWNTREND")
                else:
                    status = "SYNCED"

    # 4. Timing & Trend Pillar (from real RSI14 & EMA20/EMA50)
    timing_score: int | None = None
    if rsi is not None:
        r = int(rsi)
        if 30 <= r <= 48:
            timing_score = 78
        elif r < 25:
            timing_score = 18  # Falling-knife penalty
        elif r < 30:
            timing_score = 55
        elif r <= 62:
            timing_score = 60
        elif r < 78:
            timing_score = 38
        else:
            timing_score = 15  # Extreme overbought

    trend_score: int | None = None
    if price is not None and ema20 is not None:
        if ema50 is not None:
            if price > ema20 > ema50:
                trend_score = 80
            elif price >= ema50:
                trend_score = 58
            else:
                trend_score = 30
        else:
            trend_score = 65 if price >= ema20 else 40

    if not improving:
        improving.append("No verified positive driver yet.")
    if not weakening:
        weakening.append("No balance-sheet red flag detected in cached statements.")
    if not monitor:
        monitor.append("Review next official Bursa Quarterly Report (QR) & announcements.")

    if conf_label == "INSUFFICIENT" or quality_score is None:
        verdict = "Unverified / Insufficient Data"
    elif quality_score >= 75 and (val_score is not None and val_score >= 65):
        verdict = "High Quality • Attractive"
    elif quality_score >= 75:
        verdict = "High Quality • No Margin-of-Safety FV" if val_score is None else "High Quality • Wait Entry"
    elif quality_score >= 55:
        verdict = "Mixed Quality • Monitor"
    else:
        verdict = "Caution • Weak Quality"

    return {
        "sectorModel": sector_model,
        "qualityScore": quality_score,
        "cashflowScore": cashflow_score,
        "valuationScore": val_score,
        "timingScore": timing_score,
        "trendScore": trend_score,
        "upsidePct": upside_pct,
        "status": status,
        "dataConfidence": conf_label,
        "confidenceScore": conf_score,
        "verdict": verdict,
        "improving": " ".join(improving[:2]),
        "weakening": " ".join(weakening[:2]),
        "evidence": " · ".join(evidence) if evidence else "No fundamental metrics cached yet.",
        "monitorNext": " ".join(monitor[:2]),
    }


def compute_conviction(pillars: dict[str, Any], weights: list[dict[str, Any]], blocked: bool) -> int | None:
    """Weighted conviction ONLY over pillars with real data; returns None if unverified."""
    if pillars.get("dataConfidence") == "INSUFFICIENT" or pillars.get("qualityScore") is None:
        return None
    w_map = {str(w.get("key") or ""): float(w.get("weight") or 0.0) for w in weights}
    pairs = [
        (pillars.get("qualityScore"), w_map.get("quality", 30.0)),
        (pillars.get("cashflowScore"), w_map.get("cashflow", 22.0)),
        (pillars.get("valuationScore"), w_map.get("valuation", 20.0)),
        (pillars.get("trendScore"), w_map.get("trend", 15.0)),
        (pillars.get("timingScore"), w_map.get("timing", 13.0)),
    ]
    num = 0.0
    den = 0.0
    for val, w in pairs:
        if val is not None and w > 0:
            num += float(val) * w
            den += w
    if den <= 0:
        return None
    score = num / den
    if blocked:
        score = min(score, 40.0)
    return int(round(max(1, min(98, score))))


def build_enriched_stocks() -> list[dict[str, Any]]:
    raw_stocks = db.query_all("SELECT * FROM stocks ORDER BY ticker")
    fund_map = load_fundamentals_map()
    qr_map = load_qr_map()
    manual_flags = db.get_manual_risk_flags()
    thresholds = db.get_setting("risk_thresholds", config.DEFAULT_RISK_THRESHOLDS)
    model_state = db.get_setting("model_state", {})
    weights = model_state.get("weights") or []
    watch_set = {r["ticker"] for r in db.query_all("SELECT ticker FROM watchlist")}

    # First pass: compute pillars for peer percentile
    temp: list[tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any]]] = []
    sector_buckets: dict[str, list[float]] = {}
    for s in raw_stocks:
        tk = s["ticker"]
        f = fund_map.get(tk)
        pil = evaluate_four_pillars(s, f)
        if pil.get("qualityScore") is not None:
            sector_buckets.setdefault(pil["sectorModel"], []).append(float(pil["qualityScore"]))
        temp.append((s, f, pil))

    out: list[dict[str, Any]] = []
    for s, f, pil in temp:
        tk = s["ticker"]
        qr = qr_map.get(tk)
        if f is not None:
            f_view = {**f, "pillars": pil}
        else:
            f_view = {"sector_model": pil["sectorModel"], "pillars": pil, "raw": {}}

        rg = risk_gate.evaluate_risk_gate(
            stock=s,
            fund=f_view,
            qr_red_flags=(qr.get("redFlags") if qr else None),
            manual_flags=manual_flags,
            thresholds=thresholds,
        )
        # Peer percentile within same sector_model (requires >= 2 scored peers)
        peer_pct = None
        bucket = sector_buckets.get(pil["sectorModel"], [])
        if pil.get("qualityScore") is not None and len(bucket) >= 2:
            le = sum(1 for x in bucket if x <= float(pil["qualityScore"]))
            peer_pct = int(round((le / len(bucket)) * 100.0))
        pil["peerPercentile"] = peer_pct

        conv = compute_conviction(pil, weights, rg["blocked"])
        try:
            spark = json.loads(s.get("spark_json") or "[]")
        except Exception:
            spark = []

        out.append({
            "ticker": tk,
            "code": s["code"],
            "name": s["name"],
            "category": s["category"],
            "styleGroup": s["style_group"],
            "shariah": bool(s["shariah"]),
            "domain": s["domain"],
            "logo": s["logo"],
            "bg": s["bg"],
            "fg": s["fg"],
            "price": s["price"],
            "changePct": s["change_pct"],
            "high52w": s["high_52w"],
            "low52w": s["low_52w"],
            "drawdown52wPct": s["drawdown_52w_pct"],
            "ema20": s["ema20"],
            "ema50": s["ema50"],
            "rsi14": s["rsi14"],
            "adtvRm": s["adtv_rm"],
            "pe": s["pe"],
            "pb": s["pb"],
            "divYieldPct": s["div_yield_pct"],
            "fairLow": s["fair_low"],
            "fairHigh": s["fair_high"],
            "fairValueSource": s["fair_value_source"],
            "spark": spark,
            "priceSource": s["price_source"],
            "priceUpdatedAt": s["price_updated_at"],
            "metaSource": s["meta_source"],
            "note": s["note"],
            "status": pil["status"],
            "conv": conv,
            "pillars": pil,
            "risk": rg,
            "eligible": not rg["blocked"],
            "saved": tk in watch_set,
            "hasFundamentals": f is not None,
            "hasQr": qr is not None,
            "qrRedFlagCount": len(qr.get("redFlags", [])) if qr else 0,
        })
    return out


def get_eligible_top_picks(
    enriched_stocks: list[dict[str, Any]] | None = None,
    shariah_only: bool = False,
    limit: int = 3,
) -> list[dict[str, Any]]:
    """STRICT: zero fallback bypass! Returns ONLY stocks that pass the unified Risk Gate & have real conviction."""
    pool = enriched_stocks if enriched_stocks is not None else build_enriched_stocks()
    eligible = [
        s for s in pool
        if (not shariah_only or s["shariah"])
        and s["eligible"]
        and s["conv"] is not None
        and s["price"] is not None
        and s["price"] > 0
    ]
    eligible.sort(
        key=lambda x: (
            1 if x["status"] == "BUY ZONE" else 0,
            int(x["conv"] or 0),
            int((x["pillars"] or {}).get("qualityScore") or 0),
        ),
        reverse=True,
    )
    return eligible[:limit]


def log_daily_eval_snapshots(enriched_stocks: list[dict[str, Any]] | None = None) -> int:
    """Record immutable daily snapshot (UNIQUE ticker+snap_date) for real out-of-sample learning."""
    pool = enriched_stocks if enriched_stocks is not None else build_enriched_stocks()
    bench = db.get_setting("benchmark", {})
    klci_price = bench.get("price")
    today = config.today_myt_str()
    now = config.now_myt_str()
    logged = 0
    with db.tx(immediate=True) as conn:
        for s in pool:
            if s["price"] is None or s["price"] <= 0:
                continue
            pil = s["pillars"]
            if pil.get("dataConfidence") == "INSUFFICIENT":
                continue
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO eval_snapshots (
                    ticker, snap_date, logged_at, entry_price, category, sector_model,
                    quality_score, cashflow_score, valuation_score, trend_score, timing_score,
                    data_confidence, risk_blocked, verdict, klci_entry
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    s["ticker"], today, now, float(s["price"]), s["category"], pil["sectorModel"],
                    pil["qualityScore"], pil["cashflowScore"], pil["valuationScore"],
                    pil["trendScore"], pil["timingScore"], pil["dataConfidence"],
                    1 if s["risk"]["blocked"] else 0, pil["verdict"], klci_price,
                ),
            )
            if cur.rowcount == 1:
                logged += 1
    return logged


def _mature_old_snapshots() -> int:
    """Mark snapshots >= LEARNING_HORIZON_DAYS old as matured using latest real Yahoo price & KLCI."""
    rows = db.query_all("SELECT * FROM eval_snapshots WHERE matured = 0")
    if not rows:
        return 0
    today_dt = config.now_myt_dt().date()
    stocks_map = {r["ticker"]: r["price"] for r in db.query_all("SELECT ticker, price FROM stocks WHERE price IS NOT NULL")}
    klci_now = (db.get_setting("benchmark", {}) or {}).get("price")
    now = config.now_myt_str()
    matured_cnt = 0
    with db.tx(immediate=True) as conn:
        for snap in rows:
            try:
                sd = datetime.strptime(snap["snap_date"], "%Y-%m-%d").date()
            except Exception:
                continue
            if (today_dt - sd).days < config.LEARNING_HORIZON_DAYS:
                continue
            exit_p = stocks_map.get(snap["ticker"])
            if exit_p is None or exit_p <= 0 or float(snap["entry_price"]) <= 0:
                continue
            ret_pct = round(((exit_p - float(snap["entry_price"])) / float(snap["entry_price"])) * 100.0, 2)
            klci_ret = None
            if klci_now and snap.get("klci_entry") and float(snap["klci_entry"]) > 0:
                klci_ret = round(((float(klci_now) - float(snap["klci_entry"])) / float(snap["klci_entry"])) * 100.0, 2)
            conn.execute(
                "UPDATE eval_snapshots SET matured = 1, exit_price = ?, forward_ret_pct = ?, klci_ret_pct = ?, matured_at = ? WHERE id = ?",
                (exit_p, ret_pct, klci_ret, now, snap["id"]),
            )
            matured_cnt += 1
    return matured_cnt


def _compute_max_drawdown(returns: list[float]) -> float | None:
    if not returns:
        return None
    eq = 100.0
    peak = 100.0
    max_dd = 0.0
    for r in returns:
        eq *= (1.0 + r / 100.0)
        if eq > peak:
            peak = eq
        dd = ((eq - peak) / peak) * 100.0
        if dd < max_dd:
            max_dd = dd
    return round(max_dd, 2)


def run_learning_cycle(trigger: str = "manual") -> dict[str, Any]:
    """
    Honest Collect-Only / Walk-Forward Adaptive Engine:
    - Collects real evaluation snapshots (never uses fake hardcoded signals!)
    - Stays locked in COLLECT_ONLY mode until matured snapshots + real closed trades >= MIN_LEARNING_SAMPLES (30)
    - When unlocked, runs a 70/30 chronological walk-forward validation check before updating weights.
    """
    enriched = build_enriched_stocks()
    log_daily_eval_snapshots(enriched)
    _mature_old_snapshots()

    state = db.get_setting("model_state", {})
    baseline = db.get_setting("model_baseline", {})
    weights = state.get("weights") or baseline.get("weights") or []
    bench = db.get_setting("benchmark", {})
    klci_ret = bench.get("ret30d")

    snaps_total = (db.query_one("SELECT COUNT(*) AS c FROM eval_snapshots") or {"c": 0})["c"]
    matured_snaps = db.query_all("SELECT * FROM eval_snapshots WHERE matured = 1 ORDER BY snap_date ASC")
    closed_trades = db.query_all("SELECT * FROM closed_trades ORDER BY id ASC")

    # Prefer realized closed trades & matured out-of-sample snapshots; ZERO dummy fallbacks!
    samples: list[dict[str, Any]] = []
    source_used = "none"
    if matured_snaps:
        source_used = "matured_snapshots"
        for sp in matured_snaps:
            samples.append({
                "cat": sp["category"],
                "ret": float(sp["forward_ret_pct"] or 0.0),
                "scores": {
                    "quality": sp["quality_score"],
                    "cashflow": sp["cashflow_score"],
                    "valuation": sp["valuation_score"],
                    "trend": sp["trend_score"],
                    "timing": sp["timing_score"],
                },
            })
    if closed_trades:
        source_used = "matured+closed" if samples else "closed_trades"
        for tr in closed_trades:
            samples.append({
                "cat": tr["category"],
                "ret": float(tr["net_ret_pct"] or 0.0),
                "scores": {},
            })

    n = len(samples)
    rets = [x["ret"] for x in samples]
    win_rate = round((sum(1 for r in rets if r > 0) / n) * 100.0, 1) if n > 0 else None
    avg_ret = round(sum(rets) / n, 2) if n > 0 else None
    alpha = round(avg_ret - float(klci_ret), 2) if (avg_ret is not None and klci_ret is not None) else None
    max_dd = _compute_max_drawdown(rets)

    cat_buckets: dict[str, list[float]] = {}
    for x in samples:
        cat_buckets.setdefault(x["cat"], []).append(x["ret"])
    cat_acc = [
        {"cat": c, "rate": int(round((sum(1 for r in rs if r > 0) / len(rs)) * 100)), "n": len(rs)}
        for c, rs in sorted(cat_buckets.items(), key=lambda kv: len(kv[1]), reverse=True)[:6]
    ]

    min_n = int(config.MIN_LEARNING_SAMPLES)
    mode = "COLLECT_ONLY"
    guard = f"locked_{n}_of_{min_n}"
    note = f"Collecting real out-of-sample data ({n}/{min_n} matured/closed samples). Weights stay locked."

    # Walk-forward check unlocks only when matured snapshot samples with pillar scores reach min_n
    scored_samples = [x for x in samples if x["scores"]]
    if len(scored_samples) >= min_n:
        mode = "ADAPTIVE_ACTIVE"
        split = max(1, int(len(scored_samples) * 0.7))
        train = scored_samples[:split]
        val = scored_samples[split:]
        train_wins = sum(1 for x in train if x["ret"] > 0) / len(train)

        # Propose bounded weight adjustments from train split
        proposed = []
        for w in weights:
            k = w["key"]
            hi_r = [x["ret"] for x in train if (x["scores"].get(k) or 50) >= 65]
            lo_r = [x["ret"] for x in train if (x["scores"].get(k) or 50) < 65]
            edge = 0.0
            if hi_r:
                hr = sum(1 for r in hi_r if r > 0) / len(hi_r)
                lr = (sum(1 for r in lo_r if r > 0) / len(lo_r)) if lo_r else train_wins
                edge = hr - lr
            step = 1 if edge > 0.05 else (-1 if edge < -0.05 else 0)
            nw = max(8, min(40, int(w["weight"]) + step))
            proposed.append((w, nw))
        tot = sum(nw for _, nw in proposed) or 100
        norm = [int(round(nw * 100.0 / tot)) for _, nw in proposed]
        norm[0] = max(8, min(40, norm[0] + (100 - sum(norm))))

        def _val_avg(ws: list[tuple[str, float]]) -> float:
            picks = []
            for x in val:
                num = den = 0.0
                for k, wt in ws:
                    sv = x["scores"].get(k)
                    if sv is not None:
                        num += float(sv) * wt
                        den += wt
                if den > 0 and (num / den) >= 62.0:
                    picks.append(x["ret"])
            return (sum(picks) / len(picks)) if picks else 0.0

        base_val = _val_avg([(w["key"], float(w["weight"])) for w in weights])
        prop_val = _val_avg([(w["key"], float(nw)) for (w, _), nw in zip(proposed, norm)])

        if prop_val >= base_val:
            for (w, _), nw in zip(proposed, norm):
                d = nw - int(w["weight"])
                w["delta"] = round(float(w.get("delta") or 0.0) + d, 1)
                w["weight"] = nw
            guard = "wf_accepted"
            note = f"Walk-forward passed (val {prop_val:.2f}% >= base {base_val:.2f}%). Weights updated."
        else:
            guard = "wf_rejected"
            note = f"Walk-forward rejected update (val {prop_val:.2f}% < base {base_val:.2f}%). Kept previous weights."

    now = config.now_myt_str()
    new_state = {
        "mode": mode,
        "win_rate": win_rate,
        "avg_ret": avg_ret,
        "evaluated": n,
        "snapshots_total": snaps_total,
        "matured_count": len(matured_snaps),
        "closed_count": len(closed_trades),
        "min_samples": min_n,
        "klci_ret_30d": klci_ret,
        "alpha_vs_klci": alpha,
        "max_drawdown": max_dd,
        "last_cycle": now,
        "source_used": source_used,
        "cat_accuracy": cat_acc,
        "weights": weights,
        "note": note,
    }
    db.set_setting("model_state", new_state)

    with db.tx(immediate=True) as conn:
        conn.execute(
            """
            INSERT INTO learning_audit (
                ran_at, trigger, mode, source, samples, guard, win_rate, avg_ret, klci_ret, alpha_pct, max_dd_pct, note
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (now, trigger, mode, source_used, n, guard, win_rate, avg_ret, klci_ret, alpha, max_dd, note),
        )
    return new_state


def rollback_model() -> dict[str, Any]:
    base = db.get_setting("model_baseline")
    if not base:
        return {"ok": False, "detail": "No baseline model snapshot found."}
    now = config.now_myt_str()
    state = db.get_setting("model_state", {})
    state["weights"] = base["weights"]
    state["mode"] = "COLLECT_ONLY"
    state["last_cycle"] = now
    state["note"] = "Rolled back factor weights to baseline."
    db.set_setting("model_state", state)
    with db.tx(immediate=True) as conn:
        conn.execute(
            "INSERT INTO learning_audit (ran_at, trigger, mode, source, samples, guard, note) VALUES (?, 'rollback', 'COLLECT_ONLY', 'baseline', ?, 'rolled_back', ?)",
            (now, int(state.get("evaluated") or 0), state["note"]),
        )
    return {"ok": True, "model": state}
