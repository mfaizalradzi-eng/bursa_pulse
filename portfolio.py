"""Realistic Bursa Malaysia Portfolio Builder & Paper Trade engine (exact fees, zero Math.random!)."""
from __future__ import annotations

import math
from typing import Any

import config
import db
import scoring

PORTFOLIO_MIX = {
    "conservative": {"Dividend": 60, "Value": 30, "Growth": 10},
    "balanced": {"Dividend": 35, "Value": 35, "Growth": 30},
    "aggressive": {"Dividend": 15, "Value": 25, "Growth": 60},
}


def calc_bursa_fee_rm(trade_val_rm: float, fee_cfg: dict[str, Any] | None = None) -> float:
    """
    Exact Bursa Malaysia retail fee estimate per order:
    platform_fee + brokerage commission % + clearing fee % + stamp duty (RM1/RM1,000 block, rounded up, capped).
    """
    if trade_val_rm <= 0:
        return 0.0
    fc = fee_cfg or db.get_setting("fee_config", config.DEFAULT_FEE_CONFIG)
    platform = float(fc.get("platform_fee_rm", 3.00))
    comm = round(trade_val_rm * float(fc.get("commission_pct", 0.0003)), 2)
    clearing = round(trade_val_rm * float(fc.get("clearing_pct", 0.0003)), 2)
    blocks = math.ceil(trade_val_rm / 1000.0)
    stamp = min(float(fc.get("stamp_cap_rm", 1000.0)), blocks * float(fc.get("stamp_per_1k_rm", 1.00)))
    return round(platform + comm + clearing + stamp, 2)


def _classify_3(stock: dict[str, Any]) -> str:
    sg = str(stock.get("styleGroup") or "").lower()
    yld = stock.get("divYieldPct")
    if "growth" in sg:
        return "Growth"
    if "div" in sg or "etf" in sg or "reit" in sg or (yld is not None and float(yld) >= 4.5):
        return "Dividend"
    return "Value"


def build_plan(capital_rm: float, style: str = "balanced", shariah_only: bool = False) -> dict[str, Any]:
    """Build 100-unit Bursa lot allocation strictly from Risk-Gate-passed counters; reserves cash for exact fees."""
    cap = max(0.0, float(capital_rm or 0.0))
    st_key = style.lower().strip()
    if st_key not in PORTFOLIO_MIX:
        st_key = "balanced"
    mix = PORTFOLIO_MIX[st_key]
    fee_cfg = db.get_setting("fee_config", config.DEFAULT_FEE_CONFIG)

    eligible = [
        s for s in scoring.build_enriched_stocks()
        if s["eligible"]
        and (not shariah_only or s["shariah"])
        and s["price"] is not None and s["price"] > 0
        and s["conv"] is not None
    ]

    picks: list[dict[str, Any]] = []
    used: set[str] = set()
    total_cost = 0.0
    total_fees = 0.0

    for grp, pct in mix.items():
        budget = cap * (pct / 100.0)
        cands = sorted(
            [s for s in eligible if s["ticker"] not in used and _classify_3(s) == grp],
            key=lambda x: (int(x["conv"] or 0), int((x["pillars"] or {}).get("qualityScore") or 0)),
            reverse=True,
        )[: (3 if grp == "Growth" and st_key == "aggressive" else 2)]
        if not cands:
            continue
        per_pick = budget / len(cands)
        for s in cands:
            lot_cost = float(s["price"]) * 100.0
            lots = int(per_pick // lot_cost)
            while lots > 0:
                cost = round(lots * lot_cost, 2)
                fee = calc_bursa_fee_rm(cost, fee_cfg)
                if (total_cost + cost + total_fees + fee) <= cap:
                    used.add(s["ticker"])
                    total_cost = round(total_cost + cost, 2)
                    total_fees = round(total_fees + fee, 2)
                    picks.append({
                        "ticker": s["ticker"],
                        "code": s["code"],
                        "name": s["name"],
                        "group": grp,
                        "shariah": s["shariah"],
                        "price": float(s["price"]),
                        "lots": lots,
                        "cost": cost,
                        "fee": fee,
                        "conv": s["conv"],
                        "pe": s["pe"],
                        "divYieldPct": s["divYieldPct"],
                    })
                    break
                lots -= 1

    cash_left = round(max(0.0, cap - total_cost - total_fees), 2)
    y_num = sum((float(p["divYieldPct"]) * p["cost"]) for p in picks if p["divYieldPct"] is not None)
    y_den = sum(p["cost"] for p in picks if p["divYieldPct"] is not None)
    pe_num = sum((float(p["pe"]) * p["cost"]) for p in picks if p["pe"] is not None and p["pe"] > 0)
    pe_den = sum(p["cost"] for p in picks if p["pe"] is not None and p["pe"] > 0)

    grp_sum = {"Value": 0.0, "Growth": 0.0, "Dividend": 0.0}
    for p in picks:
        grp_sum[p["group"]] += p["cost"]
    inv = total_cost or 1.0

    return {
        "style": st_key,
        "shariahOnly": shariah_only,
        "capitalRm": round(cap, 2),
        "investedRm": total_cost,
        "estFeesRm": total_fees,
        "cashLeftRm": cash_left,
        "avgYieldPct": round(y_num / y_den, 2) if y_den > 0 else None,
        "avgPe": round(pe_num / pe_den, 1) if pe_den > 0 else None,
        "mixPct": {k: int(round((v / inv) * 100.0)) if total_cost > 0 else 0 for k, v in grp_sum.items()},
        "eligiblePoolCount": len(eligible),
        "picks": picks,
        "feeConfig": fee_cfg,
    }


def deploy_plan(capital_rm: float, style: str = "balanced", shariah_only: bool = False) -> dict[str, Any]:
    plan = build_plan(capital_rm, style, shariah_only)
    if not plan["picks"]:
        return {
            "ok": False,
            "detail": "No counters pass the Risk Gate (or capital is insufficient for 100-unit lots + Bursa fees). Sync live prices & fundamentals first.",
            "plan": plan,
        }
    now = config.now_myt_str()
    today = config.today_myt_str()
    klci_price = (db.get_setting("benchmark", {}) or {}).get("price")
    with db.tx(immediate=True) as conn:
        conn.execute("DELETE FROM paper_positions")
        conn.execute(
            "UPDATE paper_account SET capital_rm = ?, cash_rm = ?, total_fees_rm = ?, style = ?, shariah_only = ?, deployed_at = ? WHERE id = 1",
            (plan["capitalRm"], plan["cashLeftRm"], plan["estFeesRm"], plan["style"], 1 if shariah_only else 0, now),
        )
        for p in plan["picks"]:
            conn.execute(
                "INSERT INTO paper_positions (ticker, lots, avg_price, curr_price, entry_fees_rm, shariah, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (p["ticker"], p["lots"], p["price"], p["price"], p["fee"], 1 if p["shariah"] else 0, now),
            )
        equity = round(plan["cashLeftRm"] + plan["investedRm"], 2)
        conn.execute(
            "INSERT OR REPLACE INTO equity_curve (snap_date, equity_rm, cash_rm, market_val_rm, klci_price, recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
            (today, equity, plan["cashLeftRm"], plan["investedRm"], klci_price, now),
        )
    return {"ok": True, "plan": plan, "portfolio": get_paper_state()}


def trade_lot(ticker: str, delta_lots: int) -> dict[str, Any]:
    """Buy (+N) or Sell (-N) 100-unit lots with exact Bursa fee checks; sells log real closed trades."""
    tk = ticker.strip().upper()
    if not tk.endswith(".KL"):
        tk = f"{tk}.KL"
    if delta_lots == 0:
        return {"ok": False, "detail": "delta_lots cannot be 0."}

    stock = db.query_one("SELECT * FROM stocks WHERE ticker = ?", (tk,))
    if not stock or stock["price"] is None or float(stock["price"]) <= 0:
        return {"ok": False, "detail": f"No live Yahoo price available for {tk}."}
    price = float(stock["price"])
    fee_cfg = db.get_setting("fee_config", config.DEFAULT_FEE_CONFIG)
    now = config.now_myt_str()
    today = config.today_myt_str()

    if delta_lots > 0:
        # Enforce Risk Gate on new buys too!
        enriched_map = {s["ticker"]: s for s in scoring.build_enriched_stocks()}
        es = enriched_map.get(tk)
        if es and es["risk"]["blocked"]:
            return {"ok": False, "detail": f"Buy blocked by Risk Gate: {es['risk']['primaryReason']}"}
        val = round(price * 100.0 * delta_lots, 2)
        fee = calc_bursa_fee_rm(val, fee_cfg)
        total_req = round(val + fee, 2)
        with db.tx(immediate=True) as conn:
            acc = conn.execute("SELECT * FROM paper_account WHERE id = 1").fetchone()
            cash = float(acc["cash_rm"])
            if cash < total_req:
                return {"ok": False, "detail": f"Insufficient cash: need RM{total_req:.2f} (incl. RM{fee:.2f} fee), have RM{cash:.2f}."}
            pos = conn.execute("SELECT * FROM paper_positions WHERE ticker = ?", (tk,)).fetchone()
            if pos:
                old_lots = int(pos["lots"])
                new_lots = old_lots + delta_lots
                new_avg = round(((old_lots * 100.0 * float(pos["avg_price"])) + val) / (new_lots * 100.0), 4)
                new_efee = round(float(pos["entry_fees_rm"]) + fee, 2)
                conn.execute(
                    "UPDATE paper_positions SET lots = ?, avg_price = ?, curr_price = ?, entry_fees_rm = ?, updated_at = ? WHERE ticker = ?",
                    (new_lots, new_avg, price, new_efee, now, tk),
                )
            else:
                conn.execute(
                    "INSERT INTO paper_positions (ticker, lots, avg_price, curr_price, entry_fees_rm, shariah, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (tk, delta_lots, price, price, fee, int(stock["shariah"]), now),
                )
            conn.execute(
                "UPDATE paper_account SET cash_rm = ?, total_fees_rm = ? WHERE id = 1",
                (round(cash - total_req, 2), round(float(acc["total_fees_rm"]) + fee, 2)),
            )
    else:
        sell_lots = abs(delta_lots)
        with db.tx(immediate=True) as conn:
            acc = conn.execute("SELECT * FROM paper_account WHERE id = 1").fetchone()
            pos = conn.execute("SELECT * FROM paper_positions WHERE ticker = ?", (tk,)).fetchone()
            if not pos or int(pos["lots"]) < sell_lots:
                return {"ok": False, "detail": f"Insufficient lots held for {tk}."}
            old_lots = int(pos["lots"])
            avg_p = float(pos["avg_price"])
            proceeds = round(price * 100.0 * sell_lots, 2)
            exit_fee = calc_bursa_fee_rm(proceeds, fee_cfg)
            net_credit = round(proceeds - exit_fee, 2)
            prop_entry_fee = round(float(pos["entry_fees_rm"]) * (sell_lots / old_lots), 2)
            cost_basis = round(avg_p * 100.0 * sell_lots, 2)
            gross_pnl = round(proceeds - cost_basis, 2)
            total_trade_fees = round(prop_entry_fee + exit_fee, 2)
            net_pnl = round(gross_pnl - total_trade_fees, 2)
            net_ret_pct = round((net_pnl / (cost_basis + prop_entry_fee)) * 100.0, 2) if (cost_basis + prop_entry_fee) > 0 else 0.0

            rem_lots = old_lots - sell_lots
            if rem_lots == 0:
                conn.execute("DELETE FROM paper_positions WHERE ticker = ?", (tk,))
            else:
                conn.execute(
                    "UPDATE paper_positions SET lots = ?, curr_price = ?, entry_fees_rm = ?, updated_at = ? WHERE ticker = ?",
                    (rem_lots, price, round(float(pos["entry_fees_rm"]) - prop_entry_fee, 2), now, tk),
                )
            conn.execute(
                "UPDATE paper_account SET cash_rm = ?, total_fees_rm = ? WHERE id = 1",
                (round(float(acc["cash_rm"]) + net_credit, 2), round(float(acc["total_fees_rm"]) + exit_fee, 2)),
            )
            conn.execute(
                """
                INSERT INTO closed_trades (
                    ticker, category, lots, entry_price, exit_price, gross_pnl_rm, fees_rm, net_pnl_rm, net_ret_pct, reason, closed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'manual_sell', ?)
                """,
                (tk, stock["category"], sell_lots, avg_p, price, gross_pnl, total_trade_fees, net_pnl, net_ret_pct, now),
            )

    record_equity_point(today)
    return {"ok": True, "portfolio": get_paper_state()}


def record_equity_point(snap_date: str | None = None) -> None:
    st = get_paper_state()
    d = snap_date or config.today_myt_str()
    klci_p = (db.get_setting("benchmark", {}) or {}).get("price")
    with db.tx(immediate=True) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO equity_curve (snap_date, equity_rm, cash_rm, market_val_rm, klci_price, recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
            (d, st["totalEquityRm"], st["cashRm"], st["marketValRm"], klci_p, config.now_myt_str()),
        )


def mark_to_market() -> dict[str, Any]:
    """Refresh curr_price of active positions strictly from real stored Yahoo prices (NO random simulation!)."""
    now = config.now_myt_str()
    with db.tx(immediate=True) as conn:
        rows = conn.execute("SELECT ticker FROM paper_positions").fetchall()
        for r in rows:
            sr = conn.execute("SELECT price FROM stocks WHERE ticker = ?", (r["ticker"],)).fetchone()
            if sr and sr["price"] is not None and float(sr["price"]) > 0:
                conn.execute("UPDATE paper_positions SET curr_price = ?, updated_at = ? WHERE ticker = ?", (float(sr["price"]), now, r["ticker"]))
    record_equity_point()
    return get_paper_state()


def get_paper_state() -> dict[str, Any]:
    acc = db.query_one("SELECT * FROM paper_account WHERE id = 1") or {"capital_rm": 10000.0, "cash_rm": 10000.0, "total_fees_rm": 0.0, "style": "balanced", "shariah_only": 0, "deployed_at": None}
    pos_rows = db.query_all("SELECT * FROM paper_positions ORDER BY ticker")
    mkt_val = 0.0
    cost_val = 0.0
    positions = []
    for p in pos_rows:
        lots = int(p["lots"])
        avg_p = float(p["avg_price"])
        cur_p = float(p["curr_price"])
        mv = round(lots * 100.0 * cur_p, 2)
        cv = round(lots * 100.0 * avg_p, 2)
        pnl = round(mv - cv - float(p["entry_fees_rm"] or 0.0), 2)
        mkt_val += mv
        cost_val += cv
        positions.append({
            "ticker": p["ticker"],
            "lots": lots,
            "avgPrice": avg_p,
            "currPrice": cur_p,
            "entryFeesRm": float(p["entry_fees_rm"] or 0.0),
            "marketValRm": mv,
            "netUnrealizedRm": pnl,
            "shariah": bool(p["shariah"]),
            "updatedAt": p["updated_at"],
        })
    cash = round(float(acc["cash_rm"]), 2)
    cap = round(float(acc["capital_rm"]), 2)
    eq = round(cash + mkt_val, 2)
    total_pnl = round(eq - cap, 2)
    total_ret_pct = round((total_pnl / cap) * 100.0, 2) if cap > 0 else 0.0

    curve = db.query_all("SELECT * FROM equity_curve ORDER BY snap_date ASC LIMIT 120")
    closed = db.query_all("SELECT * FROM closed_trades ORDER BY id DESC LIMIT 30")

    return {
        "capitalRm": cap,
        "cashRm": cash,
        "marketValRm": round(mkt_val, 2),
        "totalFeesRm": round(float(acc["total_fees_rm"]), 2),
        "totalEquityRm": eq,
        "totalPnlRm": total_pnl,
        "totalRetPct": total_ret_pct,
        "style": acc["style"],
        "shariahOnly": bool(acc["shariah_only"]),
        "deployedAt": acc["deployed_at"],
        "positions": positions,
        "equityCurve": curve,
        "closedTrades": closed,
        "feeConfig": db.get_setting("fee_config", config.DEFAULT_FEE_CONFIG),
    }
