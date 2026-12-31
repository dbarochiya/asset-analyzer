#!/usr/bin/env python3
"""Generate a deterministic 5-year synthetic Indian tech / FAANG FIRE demo portfolio.

Outputs JSON matching index.html's portfolio schema (stdlib Python only, zero external deps).
All monetary amounts use unmistakably synthetic round figures with seeded noise.
"""

from __future__ import annotations

import argparse
import calendar
from datetime import date, datetime, timezone
import json
import math
from pathlib import Path
import random
import sys
from typing import Any

SEED = 20261231
PORTFOLIO_NAME = "Sample Portfolio (Demo)"
BASE_CURRENCY = "INR"
RISK_FREE_RATE_PCT = 7.0
INFLATION_PCT = 0.0
GENERATED_AT = "2026-12-31 18:00:00"
DAYS_PER_YEAR = 365.0

SAMPLE_TAXES: dict[str, int] = {
    "2021": 20000,
    "2022": 35000,
    "2023": 55000,
    "2024": 120000,
    "2025": 80000,
    "2026": 95000,
}

DEFAULT_BENCHMARKS_PATH = Path(__file__).resolve().parent.parent / "benchmarks.json"


def month_keys(start_year: int = 2021, end_year: int = 2026) -> list[str]:
    return [f"{y:04d}-{m:02d}" for y in range(start_year, end_year + 1) for m in range(1, 13)]


def month_end_iso(month_key: str) -> str:
    y, m = int(month_key[:4]), int(month_key[5:7])
    last_day = calendar.monthrange(y, m)[1]
    return f"{y:04d}-{m:02d}-{last_day:02d}"


def iso_to_epoch_ms(iso_date: str) -> int:
    y, m, d = int(iso_date[:4]), int(iso_date[5:7]), int(iso_date[8:10])
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp() * 1000)


def iso_to_date(iso_date: str) -> date:
    return date(int(iso_date[:4]), int(iso_date[5:7]), int(iso_date[8:10]))


def round_to(val: float, step: int) -> float:
    return float(int(round(val / step)) * step)


def pct_return_series(series: dict[str, float], months: list[str]) -> dict[str, float]:
    """Return month-over-month simple return keyed by month; first month uses prior month if available."""
    out: dict[str, float] = {}
    all_keys = sorted(series.keys())
    for idx, mk in enumerate(months):
        cur = series.get(mk)
        if idx == 0:
            prev_keys = [k for k in all_keys if k < mk]
            prev = series[prev_keys[-1]] if prev_keys else cur
        else:
            prev = series.get(months[idx - 1])
        if cur is not None and prev is not None and prev > 0:
            out[mk] = (cur / prev) - 1.0
        else:
            out[mk] = 0.0
    return out


def calc_xirr(rows: list[dict[str, Any]]) -> float | None:
    """Compute XIRR on a 365-day basis matching index.html's calcXIRR."""
    if not rows or len(rows) < 2:
        return None
    flows: list[tuple[float, float]] = []
    d0 = iso_to_date(rows[0]["date"])
    for r in rows:
        cf = float(r.get("cashflow") or 0.0)
        if abs(cf) > 0.01:
            t = (iso_to_date(r["date"]) - d0).days / DAYS_PER_YEAR
            flows.append((t, -cf))
    last = rows[-1]
    end_pv = float(last.get("total_pv") or 0.0)
    if end_pv > 0.01:
        t_end = (iso_to_date(last["date"]) - d0).days / DAYS_PER_YEAR
        flows.append((t_end, end_pv))
    if len(flows) < 2:
        return None
    if not (any(a > 0 for _, a in flows) and any(a < 0 for _, a in flows)):
        return None

    def xnpv(rate: float) -> float:
        total = 0.0
        for t, amt in flows:
            total += amt / ((1.0 + rate) ** t)
        return total

    def dxnpv(rate: float) -> float:
        total = 0.0
        for t, amt in flows:
            if t != 0.0:
                total += -t * amt / ((1.0 + rate) ** (t + 1.0))
        return total

    rate = 0.1
    for _ in range(80):
        try:
            val = xnpv(rate)
            dval = dxnpv(rate)
        except (OverflowError, ZeroDivisionError):
            break
        if not math.isfinite(val) or not math.isfinite(dval) or abs(dval) < 1e-12:
            break
        new_rate = rate - val / dval
        if not math.isfinite(new_rate) or new_rate <= -0.99 or new_rate > 50.0:
            break
        if abs(new_rate - rate) < 1e-6 and abs(xnpv(new_rate)) < 1e-2:
            return new_rate
        rate = new_rate

    brackets = [(-0.95, -0.5), (-0.5, -0.1), (-0.1, 0.25), (0.25, 1.0), (1.0, 3.0), (3.0, 10.0), (-0.98, 25.0)]
    for b_lo, b_hi in brackets:
        try:
            f_lo = xnpv(b_lo)
            f_hi = xnpv(b_hi)
        except (OverflowError, ZeroDivisionError):
            continue
        if not math.isfinite(f_lo) or not math.isfinite(f_hi) or f_lo * f_hi > 0:
            continue
        lo, hi = b_lo, b_hi
        for _ in range(64):
            mid = (lo + hi) / 2.0
            try:
                f_mid = xnpv(mid)
            except (OverflowError, ZeroDivisionError):
                break
            if not math.isfinite(f_mid):
                break
            if abs(f_mid) < 1e-4 or (hi - lo) < 1e-6:
                return mid
            if f_lo * f_mid <= 0:
                hi, f_hi = mid, f_mid
            else:
                lo, f_lo = mid, f_mid
        return (lo + hi) / 2.0
    return None


def recalc_investment_rows(raw_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Mirror index.html's recalcRows so emitted rows match live calculations 1:1."""
    cum_invested = 0.0
    gross_inflows = 0.0
    units: float | None = None
    nav_prev = 100.0
    pv_prev: float | None = None
    derived: list[dict[str, Any]] = []

    for r in raw_rows:
        cf = float(r["cashflow"])
        fc = float(r["free_cash"])
        inv = float(r["invested"])
        pv = float(r["pv"])
        cum_invested += cf
        if cf > 0:
            gross_inflows += cf
        total_pv = pv + fc
        gain_unreal = pv - inv
        gain_real = inv + fc - cum_invested
        gain_total = gain_unreal + gain_real
        ret_denom = cum_invested if cum_invested > 0.01 else (gross_inflows if gross_inflows > 0 else 0.0)
        returns_pct = (gain_total / ret_denom * 100.0) if ret_denom > 0 else 0.0

        is_exited = False
        if units is None:
            if total_pv > 0.01:
                units = total_pv / 100.0
                nav = 100.0
            else:
                nav = 100.0
        else:
            if nav_prev > 0:
                units += cf / nav_prev
            if (total_pv <= 0.01 and gross_inflows > 0) or (
                units <= 1e-6 and total_pv <= 0.01 and cum_invested <= 0.01 and gross_inflows > 0
            ):
                is_exited = True
                units = max(0.0, units)
                nav = nav_prev
            else:
                nav = (total_pv / units) if units > 0 else nav_prev

        monthly_ret = ((total_pv - pv_prev) / pv_prev * 100.0) if (pv_prev is not None and pv_prev > 0) else 0.0
        nav_chg = ((nav - nav_prev) / nav_prev * 100.0) if (nav_prev > 0 and not is_exited) else 0.0
        nav_prev = nav
        pv_prev = total_pv

        derived.append({
            "date": r["date"],
            "epoch_ms": r["epoch_ms"],
            "cashflow": round(cf, 2),
            "free_cash": round(fc, 2),
            "invested": round(inv, 2),
            "pv": round(pv, 2),
            "total_invested": round(cum_invested, 2),
            "gross_inflows": round(gross_inflows, 2),
            "total_pv": round(total_pv, 2),
            "gain_unrealised": round(gain_unreal, 2),
            "gain_realised": round(gain_real, 2),
            "gain_total": round(gain_total, 2),
            "returns_pct": round(returns_pct, 4),
            "monthly_return_pct": round(monthly_ret, 4),
            "nav_monthly_change_pct": round(nav_chg, 4),
            "nav": round(nav, 4),
            "is_exited": is_exited,
            "monthly_xirr_pct": None,
        })

    for idx in range(1, len(derived)):
        rate = calc_xirr(derived[: idx + 1])
        derived[idx]["monthly_xirr_pct"] = round(rate * 100.0, 4) if rate is not None else None
    return derived


def recalc_cash_rows(raw_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Mirror index.html's recalcCashRows."""
    prev_bal: float | None = None
    out: list[dict[str, Any]] = []
    for r in raw_rows:
        bal = float(r["pv"])
        delta = (bal - prev_bal) if prev_bal is not None else 0.0
        monthly_ret = (delta / prev_bal * 100.0) if (prev_bal is not None and prev_bal > 0) else 0.0
        prev_bal = bal
        out.append({
            "date": r["date"],
            "epoch_ms": r["epoch_ms"],
            "cashflow": 0.0,
            "free_cash": round(bal, 2),
            "invested": 0.0,
            "pv": round(bal, 2),
            "total_invested": round(bal, 2),
            "total_pv": round(bal, 2),
            "gain_unrealised": 0.0,
            "gain_realised": 0.0,
            "gain_total": 0.0,
            "returns_pct": 0.0,
            "monthly_return_pct": round(monthly_ret, 4),
            "nav_monthly_change_pct": 0.0,
            "nav": 100.0,
            "monthly_xirr_pct": None,
        })
    return out


def compute_flat_months_stats(rows: list[dict[str, Any]]) -> tuple[int, int, float]:
    intervals = 0
    flat_count = 0
    for i in range(1, len(rows)):
        if rows[i].get("is_exited"):
            continue
        intervals += 1
        chg = float(rows[i].get("nav_monthly_change_pct") or 0.0)
        if abs(chg) < 0.05:
            flat_count += 1
    pct = round((flat_count / intervals) * 100.0, 2) if intervals > 0 else 0.0
    return intervals, flat_count, pct


def compute_investment_analytics(name: str, rows: list[dict[str, Any]], currency: str) -> dict[str, Any]:
    nav_changes = [float(r["nav_monthly_change_pct"] or 0.0) for r in rows[1:]]
    navs = [float(r["nav"] or 100.0) for r in rows]

    best_idx = max(range(len(nav_changes)), key=lambda i: nav_changes[i]) if nav_changes else 0
    worst_idx = min(range(len(nav_changes)), key=lambda i: nav_changes[i]) if nav_changes else 0
    best_row = rows[best_idx + 1] if nav_changes else rows[0]
    worst_row = rows[worst_idx + 1] if nav_changes else rows[0]

    intervals, _, flat_pct = compute_flat_months_stats(rows)
    is_illiquid = intervals >= 6 and flat_pct >= 60.0

    peak = navs[0] if navs else 100.0
    max_dd = 0.0
    for nv in navs:
        if nv > peak:
            peak = nv
        dd = ((peak - nv) / peak * 100.0) if peak > 0 else 0.0
        if dd > max_dd:
            max_dd = dd
    cur_dd = max(0.0, (peak - navs[-1]) / peak * 100.0) if (navs and peak > 0) else 0.0

    max_neg = 0
    cur_neg = 0
    for chg in nav_changes:
        cur_neg = (cur_neg + 1) if chg < 0 else 0
        if cur_neg > max_neg:
            max_neg = cur_neg

    avg_chg = (sum(nav_changes) / len(nav_changes)) if nav_changes else 0.0
    var = (sum((x - avg_chg) ** 2 for x in nav_changes) / len(nav_changes)) if nav_changes else 0.0
    vol_ann = math.sqrt(var) * math.sqrt(12.0)

    xirr_rate = calc_xirr(rows)
    xirr_pct = round(xirr_rate * 100.0, 4) if xirr_rate is not None else None
    sharpe = (
        round((xirr_pct - RISK_FREE_RATE_PCT) / vol_ann, 2)
        if (not is_illiquid and xirr_pct is not None and vol_ann > 0)
        else None
    )

    last = rows[-1]
    return {
        "name": name,
        "xirr_pct": xirr_pct,
        "start_date": rows[0]["date"],
        "end_date": last["date"],
        "num_months": len(rows),
        "final_total_invested": last["total_invested"],
        "gross_inflows": last["gross_inflows"],
        "is_exited": bool(last["is_exited"]),
        "final_invested_cost": last["invested"],
        "final_free_cash": last["free_cash"],
        "final_pv": last["pv"],
        "final_total_pv": last["total_pv"],
        "final_gain_total": last["gain_total"],
        "final_gain_unrealised": last["gain_unrealised"],
        "final_gain_realised": last["gain_realised"],
        "final_returns_pct": last["returns_pct"],
        "final_nav": last["nav"],
        "best_month": {
            "date": best_row["date"],
            "monthly_return_pct": nav_changes[best_idx] if nav_changes else 0.0,
            "gain_total": best_row["gain_total"],
        },
        "worst_month": {
            "date": worst_row["date"],
            "monthly_return_pct": nav_changes[worst_idx] if nav_changes else 0.0,
            "gain_total": worst_row["gain_total"],
        },
        "max_drawdown_pct": None if is_illiquid else round(max_dd, 2),
        "current_drawdown_pct": None if is_illiquid else round(cur_dd, 2),
        "max_consecutive_negative_months": max_neg,
        "avg_monthly_return_pct": round(avg_chg, 2),
        "volatility_pct": None if is_illiquid else round(vol_ann, 2),
        "nav_volatility_pct": None if is_illiquid else round(vol_ann, 2),
        "sharpe_ratio": sharpe,
        "is_illiquid": is_illiquid,
        "flat_months_pct": flat_pct,
        "currency": currency,
        "base_currency": BASE_CURRENCY,
        "fx_missing": False,
        "fx_rate": 1,
    }


def compute_cash_analytics(name: str, rows: list[dict[str, Any]], yield_pct: float, currency: str) -> dict[str, Any]:
    last = rows[-1]
    return {
        "name": name,
        "type": "cash",
        "yield_pct": yield_pct,
        "start_date": rows[0]["date"],
        "end_date": last["date"],
        "num_months": len(rows),
        "final_total_pv": last["pv"],
        "final_free_cash": last["pv"],
        "final_total_invested": last["pv"],
        "final_invested_cost": 0.0,
        "final_gain_total": 0.0,
        "final_gain_realised": 0.0,
        "final_gain_unrealised": 0.0,
        "final_returns_pct": 0.0,
        "final_nav": 100.0,
        "xirr_pct": None,
        "max_drawdown_pct": 0.0,
        "nav_volatility_pct": 0.0,
        "sharpe_ratio": None,
        "is_illiquid": False,
        "flat_months_pct": 0.0,
        "currency": currency,
        "base_currency": BASE_CURRENCY,
        "fx_missing": False,
        "fx_rate": 1,
    }


def simulate_investment_account(
    months: list[str],
    cashflows: dict[str, float],
    monthly_returns: dict[str, float],
    step: int,
    exit_month: str | None = None,
) -> list[dict[str, Any]]:
    """Build round monthly rows while maintaining proportional cost basis on withdrawals."""
    raw_rows: list[dict[str, Any]] = []
    pv_exact = 0.0
    cost_basis = 0.0

    for idx, mk in enumerate(months):
        iso = month_end_iso(mk)
        ep = iso_to_epoch_ms(iso)

        if exit_month is not None and mk == exit_month:
            pre_exit_pv = pv_exact * (1.0 + monthly_returns.get(mk, 0.0))
            exit_amt = max(step, round_to(pre_exit_pv, step))
            raw_rows.append({
                "date": iso,
                "epoch_ms": ep,
                "cashflow": -exit_amt,
                "free_cash": 0.0,
                "invested": 0.0,
                "pv": 0.0,
            })
            break

        cf = float(cashflows.get(mk, 0.0))
        if idx == 0:
            # First-month deposit enters at month start and sees modest partial-month move
            pv_exact = cf * (1.0 + 0.5 * monthly_returns.get(mk, 0.0))
            cost_basis = cf
        else:
            pv_grown = pv_exact * (1.0 + monthly_returns.get(mk, 0.0))
            if cf > 0:
                pv_exact = pv_grown + cf
                cost_basis += cf
            elif cf < 0:
                if pv_grown > 0:
                    sell_ratio = min(1.0, abs(cf) / pv_grown)
                    cost_basis = max(0.0, cost_basis * (1.0 - sell_ratio))
                pv_exact = max(0.0, pv_grown + cf)
            else:
                pv_exact = pv_grown

        pv_rounded = max(0.0, round_to(pv_exact, step))
        inv_rounded = max(0.0, round_to(cost_basis, step))
        raw_rows.append({
            "date": iso,
            "epoch_ms": ep,
            "cashflow": cf,
            "free_cash": 0.0,
            "invested": inv_rounded,
            "pv": pv_rounded,
        })

    return recalc_investment_rows(raw_rows)


def build_combined_inr(accounts: list[dict[str, Any]], fx_usdinr: dict[str, float]) -> dict[str, Any]:
    """Build combined portfolio rows in INR base currency excluding cash accounts."""
    inv_entries: list[list[dict[str, Any]]] = []
    for acc in accounts:
        if acc.get("type") == "cash":
            continue
        cur = acc.get("currency", BASE_CURRENCY)
        if cur == BASE_CURRENCY:
            inv_entries.append(acc["rows"])
        else:
            scaled = []
            for r in acc["rows"]:
                rate = fx_usdinr[r["date"][:7]]
                scaled.append({
                    "date": r["date"],
                    "epoch_ms": r["epoch_ms"],
                    "cashflow": r["cashflow"] * rate,
                    "free_cash": r["free_cash"] * rate,
                    "invested": r["invested"] * rate,
                    "pv": r["pv"] * rate,
                })
            inv_entries.append(recalc_investment_rows(scaled))

    all_dates = sorted({r["date"] for rows in inv_entries for r in rows})
    c_units: float | None = None
    c_nav_prev = 100.0
    c_pv_prev: float | None = None
    aggregated: list[dict[str, Any]] = []

    for d in all_dates:
        tot_cf = tot_fc = tot_inv = tot_pv = tot_unreal = tot_real = tot_gain = tot_invested = tot_gross_in = 0.0
        for rows in inv_entries:
            valid = None
            for r in rows:
                if r["date"] == d:
                    tot_cf += r["cashflow"]
                if r["date"] <= d:
                    valid = r
                else:
                    break
            if valid is not None:
                tot_fc += valid["free_cash"]
                tot_inv += valid["invested"]
                tot_pv += valid["pv"]
                tot_invested += valid["total_invested"]
                tot_gross_in += valid["gross_inflows"]
                tot_unreal += valid["gain_unrealised"]
                tot_real += valid["gain_realised"]
                tot_gain += valid["gain_total"]

        tot_total_pv = tot_pv + tot_fc
        is_exited = False
        if c_units is None:
            if tot_total_pv > 0.01:
                c_units = tot_total_pv / 100.0
                c_nav = 100.0
            else:
                c_nav = 100.0
        else:
            if c_nav_prev > 0:
                c_units += tot_cf / c_nav_prev
            if (tot_total_pv <= 0.01 and tot_gross_in > 0) or (
                c_units <= 1e-6 and tot_total_pv <= 0.01 and tot_invested <= 0.01 and tot_gross_in > 0
            ):
                is_exited = True
                c_units = max(0.0, c_units)
                c_nav = c_nav_prev
            else:
                c_nav = (tot_total_pv / c_units) if c_units > 0 else c_nav_prev

        nav_chg = ((c_nav - c_nav_prev) / c_nav_prev * 100.0) if (c_nav_prev > 0 and not is_exited) else 0.0
        c_nav_prev = c_nav
        monthly_ret = ((tot_total_pv - c_pv_prev) / c_pv_prev * 100.0) if (c_pv_prev is not None and c_pv_prev > 0) else 0.0
        c_pv_prev = tot_total_pv
        ret_denom = tot_invested if tot_invested > 0.01 else (tot_gross_in if tot_gross_in > 0 else 0.0)
        returns_pct = (tot_gain / ret_denom * 100.0) if ret_denom > 0 else 0.0

        aggregated.append({
            "date": d,
            "epoch_ms": iso_to_epoch_ms(d),
            "cashflow": round(tot_cf, 2),
            "free_cash": round(tot_fc, 2),
            "invested": round(tot_inv, 2),
            "pv": round(tot_pv, 2),
            "total_invested": round(tot_invested, 2),
            "gross_inflows": round(tot_gross_in, 2),
            "total_pv": round(tot_total_pv, 2),
            "gain_unrealised": round(tot_unreal, 2),
            "gain_realised": round(tot_real, 2),
            "gain_total": round(tot_gain, 2),
            "returns_pct": round(returns_pct, 4),
            "nav": round(c_nav, 4),
            "is_exited": is_exited,
            "monthly_return_pct": round(monthly_ret, 4),
            "nav_monthly_change_pct": round(nav_chg, 4),
            "monthly_xirr_pct": None,
        })

    for idx in range(1, len(aggregated)):
        rate = calc_xirr(aggregated[: idx + 1])
        aggregated[idx]["monthly_xirr_pct"] = round(rate * 100.0, 4) if rate is not None else None

    last = aggregated[-1]
    return {
        "rows": aggregated,
        "final_total_invested": last["total_invested"],
        "final_invested_cost": last["invested"],
        "final_free_cash": last["free_cash"],
        "final_total_pv": last["total_pv"],
        "final_total_gain": last["gain_total"],
        "final_gain_realised": last["gain_realised"],
        "final_gain_unrealised": last["gain_unrealised"],
        "final_returns_pct": last["returns_pct"],
        "final_nav": last["nav"],
        "total_months_tracked": len(aggregated),
    }


def generate_demo_payload(benchmarks_path: Path = DEFAULT_BENCHMARKS_PATH) -> dict[str, Any]:
    bm = json.loads(benchmarks_path.read_text(encoding="utf-8"))
    series = bm["series"]
    fx_usdinr: dict[str, float] = bm["fx"]["USDINR"]

    months = month_keys(2021, 2026)
    rng = random.Random(SEED)

    nifty_ret = pct_return_series(series["Nifty 50"], months)
    midcap_ret = pct_return_series(series["Midcap 150"], months)
    smallcap_ret = pct_return_series(series["Smallcap 250"], months)
    nasdaq_ret = pct_return_series(series["Nasdaq"], months)
    sp500_ret = pct_return_series(series["S&P 500"], months)

    gold_inr = {mk: series["Gold"][mk] * fx_usdinr[mk] for mk in series["Gold"] if mk in fx_usdinr}
    gold_inr_ret = pct_return_series(gold_inr, months)

    # 1. Nifty 50 Index (INR core anchor SIP)
    nifty_cf = {
        mk: 50000.0 if mk[:4] in ("2021", "2022") else (60000.0 if mk[:4] in ("2023", "2024") else 75000.0)
        for mk in months
    }
    nifty_sim_ret = {
        mk: max(-0.20, min(0.20, nifty_ret[mk] + 0.0010 + rng.gauss(0.0, 0.0035)))
        for mk in months
    }
    nifty_rows = simulate_investment_account(months, nifty_cf, nifty_sim_ret, step=1000)

    # 2. Flexi & Midcap MF (strong 2021-24 run, soft/flat 2026 -> triggers COOLING Regime Shift)
    flexi_cf = {
        mk: 30000.0 if mk[:4] in ("2021", "2022") else (35000.0 if mk[:4] in ("2023", "2024") else 40000.0)
        for mk in months
    }
    flexi_sim_ret: dict[str, float] = {}
    for mk in months:
        if mk[:4] == "2026":
            # Soft/flat trailing 12M relative to its strong inception CAGR
            r = 0.45 * midcap_ret[mk] - 0.004 + rng.gauss(0.0, 0.008)
        elif mk[:4] == "2025":
            r = 0.90 * midcap_ret[mk] + 0.0005 + rng.gauss(0.0, 0.009)
        else:
            r = midcap_ret[mk] + 0.0020 + rng.gauss(0.0, 0.008)
        flexi_sim_ret[mk] = max(-0.25, min(0.25, r))
    flexi_rows = simulate_investment_account(months, flexi_cf, flexi_sim_ret, step=1000)

    # 3. US RSUs (Tech Co) (USD quarterly vests + 2 partial sells)
    rsu_cf: dict[str, float] = {}
    for mk in months:
        yr, mo = mk[:4], int(mk[5:7])
        if mo in (1, 4, 7, 10):
            rsu_cf[mk] = 5000.0 if yr in ("2021", "2022") else (6000.0 if yr in ("2023", "2024") else 8000.0)
        else:
            rsu_cf[mk] = 0.0
    rsu_cf["2023-06"] = -10000.0
    rsu_cf["2025-09"] = -15000.0
    rsu_sim_ret = {
        mk: max(-0.25, min(0.25, 0.75 * nasdaq_ret[mk] + 0.25 * sp500_ret[mk] + 0.0018 + rng.gauss(0.0, 0.012)))
        for mk in months
    }
    rsu_rows = simulate_investment_account(months, rsu_cf, rsu_sim_ret, step=100)

    # 4. EPF & PPF (steady INR compounding ~0.65%/mo -> ~8.1% p.a., strictly not illiquid)
    epf_cf = {mk: 20000.0 for mk in months}
    epf_sim_ret = {
        mk: max(0.0045, min(0.0085, 0.0065 + rng.gauss(0.0, 0.0004)))
        for mk in months
    }
    epf_rows = simulate_investment_account(months, epf_cf, epf_sim_ret, step=1000)

    # 5. Gold (ETF / SGB) (periodic round INR lumpsums tracking INR gold)
    gold_cf = {mk: 0.0 for mk in months}
    gold_lumpsums = {
        "2021-01": 100000.0,
        "2021-11": 100000.0,
        "2022-05": 100000.0,
        "2022-10": 100000.0,
        "2023-04": 150000.0,
        "2023-11": 150000.0,
        "2024-05": 150000.0,
        "2024-10": 150000.0,
        "2025-05": 200000.0,
        "2025-11": 200000.0,
        "2026-04": 200000.0,
        "2026-10": 200000.0,
    }
    gold_cf.update(gold_lumpsums)
    gold_sim_ret = {
        mk: max(-0.20, min(0.20, gold_inr_ret[mk] + rng.gauss(0.0, 0.004)))
        for mk in months
    }
    gold_rows = simulate_investment_account(months, gold_cf, gold_sim_ret, step=1000)

    # 6. Smallcap Swing (active 2021-01..2024-06, full profitable exit in 2024-07)
    sc_months = [mk for mk in months if mk <= "2024-07"]
    sc_cf = {mk: (100000.0 if mk == "2021-01" else (0.0 if mk == "2024-07" else 20000.0)) for mk in sc_months}
    sc_sim_ret = {
        mk: max(-0.25, min(0.25, smallcap_ret[mk] + 0.0015 + rng.gauss(0.0, 0.010)))
        for mk in sc_months
    }
    sc_rows = simulate_investment_account(sc_months, sc_cf, sc_sim_ret, step=1000, exit_month="2024-07")

    # 7. Emergency & Cash (72 rows of round reserve balances stepping Rs 6L -> Rs 9L)
    cash_raw_rows: list[dict[str, Any]] = []
    for idx, mk in enumerate(months):
        iso = month_end_iso(mk)
        bal = 600000.0 + ((idx + 1) // 6) * 25000.0
        if bal > 900000.0:
            bal = 900000.0
        cash_raw_rows.append({
            "date": iso,
            "epoch_ms": iso_to_epoch_ms(iso),
            "pv": bal,
        })
    cash_rows = recalc_cash_rows(cash_raw_rows)

    accounts: list[dict[str, Any]] = [
        {
            "name": "Nifty 50 Index",
            "type": "investment",
            "currency": "INR",
            "rows": nifty_rows,
            "analytics": compute_investment_analytics("Nifty 50 Index", nifty_rows, "INR"),
        },
        {
            "name": "Flexi & Midcap MF",
            "type": "investment",
            "currency": "INR",
            "rows": flexi_rows,
            "analytics": compute_investment_analytics("Flexi & Midcap MF", flexi_rows, "INR"),
        },
        {
            "name": "US RSUs (Tech Co)",
            "type": "investment",
            "currency": "USD",
            "rows": rsu_rows,
            "analytics": compute_investment_analytics("US RSUs (Tech Co)", rsu_rows, "USD"),
        },
        {
            "name": "EPF & PPF",
            "type": "investment",
            "currency": "INR",
            "rows": epf_rows,
            "analytics": compute_investment_analytics("EPF & PPF", epf_rows, "INR"),
        },
        {
            "name": "Gold (ETF / SGB)",
            "type": "investment",
            "currency": "INR",
            "rows": gold_rows,
            "analytics": compute_investment_analytics("Gold (ETF / SGB)", gold_rows, "INR"),
        },
        {
            "name": "Smallcap Swing",
            "type": "investment",
            "currency": "INR",
            "rows": sc_rows,
            "analytics": compute_investment_analytics("Smallcap Swing", sc_rows, "INR"),
        },
        {
            "name": "Emergency & Cash",
            "type": "cash",
            "currency": "INR",
            "yield_pct": 6.5,
            "rows": cash_rows,
            "analytics": compute_cash_analytics("Emergency & Cash", cash_rows, 6.5, "INR"),
        },
    ]

    return {
        "generated_at": GENERATED_AT,
        "portfolio_name": PORTFOLIO_NAME,
        "settings": {
            "rfr": RISK_FREE_RATE_PCT,
            "inflation": INFLATION_PCT,
            "currency": BASE_CURRENCY,
        },
        "taxes": dict(SAMPLE_TAXES),
        "accounts": accounts,
        "combined": build_combined_inr(accounts, fx_usdinr),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate deterministic 5-year synthetic demo portfolio JSON.")
    parser.add_argument("--out", type=Path, default=None, help="Output JSON file path (default: stdout).")
    parser.add_argument(
        "--benchmarks",
        type=Path,
        default=DEFAULT_BENCHMARKS_PATH,
        help="Path to benchmarks.json (default: repository root benchmarks.json).",
    )
    parser.add_argument("--compact", action="store_true", help="Emit minified JSON without indentation.")
    args = parser.parse_args(argv)

    payload = generate_demo_payload(args.benchmarks)
    rendered = json.dumps(payload, indent=None if args.compact else 2, separators=(",", ":") if args.compact else None)
    rendered += "\n"

    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(rendered, encoding="utf-8")
    else:
        sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
