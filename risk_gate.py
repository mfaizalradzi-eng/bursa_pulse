"""Single-door fail-closed Risk Gate & Bursa QR PDF red-flag scanner."""
from __future__ import annotations

import re
from typing import Any

# Critical Bursa Malaysia distress / legal / default keywords for raw QR PDF scanning
QR_RED_FLAG_PATTERNS: list[tuple[str, str]] = [
    ("PN17_GN3", r"\b(?:pn\s*17|gn\s*3|practice\s+note\s+17|guidance\s+note\s+3)\b"),
    ("EVENT_OF_DEFAULT", r"\b(?:event(?:s)?\s+of\s+default|default\s+in\s+payment|cross[-\s]default|sukuk\s+default|missed\s+payment)\b"),
    ("UNPAID_DIVIDEND", r"\b(?:unpaid\s+dividend|overdue\s+dividend|dividend.{0,30}(?:remain(?:s|ed)?\s+unpaid|overdue|failed\s+to\s+pay))\b"),
    ("GOING_CONCERN", r"\b(?:material\s+uncertainty.{0,35}going\s+concern|going\s+concern\s+(?:doubt|uncertainty|issue)|disclaimer\s+of\s+opinion|adverse\s+opinion)\b"),
    ("LITIGATION", r"\b(?:material\s+litigation|winding[-\s]up\s+petition|injunction|receivership|judicial\s+management|sued\s+by\s+bursa|lawsuit.{0,30}(?:filed|served))\b"),
    ("TRADING_SUSPENSION", r"\b(?:suspension\s+of\s+trading|suspended\s+from\s+trading)\b"),
]

_NEGATION_RE = re.compile(
    r"\b(?:no|not|nil|none|neither|free\s+of|without|no\s+material|does\s+not\s+trigger|not\s+triggered|no\s+pending|no\s+instance(?:s)?\s+of)\b",
    re.I,
)


def scan_qr_red_flags(compact_text: str) -> list[dict[str, str]]:
    """Scan compact extracted QR PDF text for critical distress flags with simple negation guard."""
    hits: list[dict[str, str]] = []
    seen_codes: set[str] = set()
    for code, pat in QR_RED_FLAG_PATTERNS:
        for m in re.finditer(pat, compact_text, flags=re.I):
            lookback = compact_text[max(0, m.start() - 42):m.start()]
            # Skip obvious negations like "no material litigation" or "not classified as PN17"
            if _NEGATION_RE.search(lookback[-32:]):
                continue
            if code in seen_codes:
                continue
            seen_codes.add(code)
            s_idx = max(0, m.start() - 35)
            e_idx = min(len(compact_text), m.end() + 105)
            hits.append({
                "code": code,
                "snippet": compact_text[s_idx:e_idx].strip(),
            })
    return hits


def evaluate_risk_gate(
    stock: dict[str, Any],
    fund: dict[str, Any] | None,
    qr_red_flags: list[dict[str, str]] | None,
    manual_flags: dict[str, dict[str, Any]],
    thresholds: dict[str, Any],
) -> dict[str, Any]:
    """
    Fail-closed unified Risk Gate used across Screener, Top Radar, Portfolio Builder, Paper Trade, and Telegram.
    Returns level: 'OK' | 'WATCH' | 'BLOCKED' and full per-rule audit list.
    """
    tk = str(stock.get("ticker") or "").upper()
    code_s = str(stock.get("code") or "").strip().upper()
    price = stock.get("price")
    change_pct = stock.get("change_pct")
    dd_52w = stock.get("drawdown_52w_pct")
    rsi = stock.get("rsi14")
    adtv = stock.get("adtv_rm")

    min_price = float(thresholds.get("min_price_rm", 0.20))
    min_adtv = float(thresholds.get("min_adtv_rm", 500_000.0))
    max_dd = float(thresholds.get("max_52w_drawdown_pct", 45.0))
    watch_dd = float(thresholds.get("watch_52w_drawdown_pct", 30.0))
    max_drop = float(thresholds.get("max_daily_drop_pct", 8.0))
    rsi_lo = int(thresholds.get("rsi_oversold_block", 25))
    rsi_hi = int(thresholds.get("rsi_overbought_block", 78))

    checks: list[dict[str, str]] = []
    block_flags: list[str] = []
    watch_flags: list[str] = []
    reasons: list[str] = []

    # 1. Manual / Governance Blacklist (match ticker OR 4-digit Bursa code)
    mf = manual_flags.get(tk) or (manual_flags.get(f"{code_s}.KL") if code_s else None)
    if mf and mf.get("exclude"):
        flag_name = f"MANUAL:{mf.get('flag', 'RISK')}"
        block_flags.append(flag_name)
        msg = mf.get("reason") or f"Manually flagged ({mf.get('flag', 'RISK')})."
        reasons.append(msg)
        checks.append({"rule": "Manual Blacklist", "status": "BLOCKED", "detail": msg})
    elif mf:
        watch_flags.append(f"MANUAL:{mf.get('flag', 'WATCH')}")
        checks.append({"rule": "Manual Watch", "status": "WATCH", "detail": mf.get("reason") or "Watched manually."})
    else:
        checks.append({"rule": "Manual Blacklist", "status": "PASS", "detail": "No manual exclusion."})

    # 2. QR PDF Red-Flag Scan
    qr_flags = qr_red_flags or []
    if qr_flags:
        codes = ", ".join(x.get("code", "FLAG") for x in qr_flags[:4])
        block_flags.append("QR_RED_FLAG")
        msg = f"QR PDF flagged: {codes}."
        reasons.append(msg)
        checks.append({"rule": "QR PDF Red Flags", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "QR PDF Red Flags", "status": "PASS", "detail": "No distress keyword detected (or no QR uploaded)."})

    # 3. Price Sync & Penny Floor (fail-closed)
    if price is None or float(price) <= 0:
        block_flags.append("UNPRICED")
        reasons.append("No live Yahoo price synced yet.")
        checks.append({"rule": "Live Price", "status": "BLOCKED", "detail": "Not synced from Yahoo Finance."})
    elif float(price) < min_price:
        block_flags.append("PENNY_RISK")
        msg = f"Price RM{float(price):.3f} below RM{min_price:.2f} floor."
        reasons.append(msg)
        checks.append({"rule": "Price Floor", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "Price Floor", "status": "PASS", "detail": f"RM{float(price):.2f} >= RM{min_price:.2f}."})

    # 4. 52-Week Drawdown Gate (catches slow-motion collapses like RM0.91 -> RM0.45 early!)
    if dd_52w is None:
        watch_flags.append("NO_52W_DATA")
        checks.append({"rule": "52W Drawdown", "status": "WATCH", "detail": "52-week history not yet synced."})
    elif float(dd_52w) >= max_dd:
        block_flags.append("DRAWDOWN_52W")
        msg = f"Down {float(dd_52w):.1f}% from 52W high (>= {max_dd:.0f}% block)."
        reasons.append(msg)
        checks.append({"rule": "52W Drawdown", "status": "BLOCKED", "detail": msg})
    elif float(dd_52w) >= watch_dd:
        watch_flags.append("DEEP_PULLBACK")
        checks.append({"rule": "52W Drawdown", "status": "WATCH", "detail": f"Down {float(dd_52w):.1f}% from 52W high (>= {watch_dd:.0f}% watch)."})
    else:
        checks.append({"rule": "52W Drawdown", "status": "PASS", "detail": f"Down {float(dd_52w):.1f}% from 52W high."})

    # 5. Falling-Knife Daily Shock
    if change_pct is not None and float(change_pct) <= -max_drop:
        block_flags.append("FALLING_KNIFE")
        msg = f"Sharp daily drop {float(change_pct):.1f}% (<= -{max_drop:.0f}%)."
        reasons.append(msg)
        checks.append({"rule": "Daily Shock", "status": "BLOCKED", "detail": msg})
    elif change_pct is not None:
        checks.append({"rule": "Daily Shock", "status": "PASS", "detail": f"Daily move {float(change_pct):+.1f}%."})

    # 6. RSI Extremes (both collapse < 25 and blow-off >= 78 now enforced!)
    if rsi is None:
        checks.append({"rule": "RSI 14 Band", "status": "WATCH", "detail": "RSI not synced."})
    elif int(rsi) <= rsi_lo:
        block_flags.append("RSI_COLLAPSE")
        msg = f"Extreme weak RSI {int(rsi)} (<= {rsi_lo} collapse guard)."
        reasons.append(msg)
        checks.append({"rule": "RSI 14 Band", "status": "BLOCKED", "detail": msg})
    elif int(rsi) >= rsi_hi:
        block_flags.append("RSI_OVERBOUGHT")
        msg = f"Extreme overbought RSI {int(rsi)} (>= {rsi_hi} overheat guard)."
        reasons.append(msg)
        checks.append({"rule": "RSI 14 Band", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "RSI 14 Band", "status": "PASS", "detail": f"RSI {int(rsi)} within {rsi_lo + 1}–{rsi_hi - 1}."})

    # 7. Liquidity ADTV (STRICT FAIL-CLOSED: missing volume is BLOCKED!)
    if adtv is None or float(adtv) <= 0:
        block_flags.append("NO_LIQUIDITY_DATA")
        msg = "No ADTV volume data available (fail-closed)."
        reasons.append(msg)
        checks.append({"rule": "Liquidity (ADTV)", "status": "BLOCKED", "detail": msg})
    elif float(adtv) < min_adtv:
        block_flags.append("LOW_LIQUIDITY")
        msg = f"ADTV RM{float(adtv):,.0f} < RM{min_adtv:,.0f}."
        reasons.append(msg)
        checks.append({"rule": "Liquidity (ADTV)", "status": "BLOCKED", "detail": msg})
    else:
        checks.append({"rule": "Liquidity (ADTV)", "status": "PASS", "detail": f"ADTV RM{float(adtv):,.0f}."})

    # 8. Fundamental Confidence & Balance-Sheet Distress
    pil = (fund or {}).get("pillars") or {}
    conf = str(pil.get("dataConfidence") or "INSUFFICIENT").upper()
    sector_model = str(pil.get("sectorModel") or (fund or {}).get("sector_model") or "GENERAL")
    raw_f = (fund or {}).get("raw") or {}

    if conf == "INSUFFICIENT":
        block_flags.append("INSUFFICIENT_DATA")
        msg = "Fundamental statements incomplete / not fetched."
        reasons.append(msg)
        checks.append({"rule": "Data Confidence", "status": "BLOCKED", "detail": msg})
    elif conf == "PARTIAL":
        watch_flags.append("PARTIAL_DATA")
        checks.append({"rule": "Data Confidence", "status": "WATCH", "detail": "Partial fundamental coverage."})
    else:
        checks.append({"rule": "Data Confidence", "status": "PASS", "detail": "HIGH confidence statements."})

    if sector_model not in ("BANK", "REIT", "ETF"):
        if raw_f.get("stress30Pass") is False:
            block_flags.append("DEBT_STRESS_FAIL")
            msg = "Fails -30% EBIT interest-coverage stress test."
            reasons.append(msg)
            checks.append({"rule": "Debt Stress (-30% EBIT)", "status": "BLOCKED", "detail": msg})
        elif raw_f.get("stress30Pass") is True:
            checks.append({"rule": "Debt Stress (-30% EBIT)", "status": "PASS", "detail": f"Int. Cov {raw_f.get('interestCoverage', '—')}."})

        cfo_n = raw_f.get("cfoTotalNum")
        ni_n = raw_f.get("niTotalNum")
        if cfo_n is not None and ni_n is not None and cfo_n <= 0 and ni_n <= 0:
            block_flags.append("CASH_BURN")
            msg = "Cumulative Net Income & Operating Cash Flow both negative."
            reasons.append(msg)
            checks.append({"rule": "Cash Burn Check", "status": "BLOCKED", "detail": msg})

        if raw_f.get("receivablesAlert"):
            watch_flags.append("RECEIVABLES_SPIKE")
            checks.append({
                "rule": "Receivables Forensic",
                "status": "WATCH",
                "detail": f"Receivables grew {raw_f.get('receivablesGrowth', 'fast')} vs revenue.",
            })

    if block_flags:
        level = "BLOCKED"
        blocked = True
    elif watch_flags:
        level = "WATCH"
        blocked = False
    else:
        level = "OK"
        blocked = False

    return {
        "blocked": blocked,
        "level": level,
        "flags": block_flags + watch_flags,
        "blockFlags": block_flags,
        "watchFlags": watch_flags,
        "reasons": reasons,
        "primaryReason": reasons[0] if reasons else ("Watch flags active" if watch_flags else "Passes all gates"),
        "checks": checks,
    }
