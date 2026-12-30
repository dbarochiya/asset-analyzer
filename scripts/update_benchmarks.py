#!/usr/bin/env python3
"""Fetch monthly market benchmark closes via yfinance and write benchmarks.json."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import math
from pathlib import Path
import sys
import yfinance as yf

# Note: ^CNXSC currently only serves 1 month on Yahoo Finance, so we track
# Nifty Smallcap 250 (NIFTYSMLCAP250.NS) alongside ^NSEMDCP50 for full 2018+ history.
BENCHMARK_TICKERS: dict[str, str] = {
    "Nifty 50": "^NSEI",
    "Midcap 150": "^NSEMDCP50",
    "Smallcap 250": "NIFTYSMLCAP250.NS",
    "Nasdaq": "^IXIC",
    "Gold": "GC=F",
    "S&P 500": "^GSPC",
    "Total World": "VT",
}

FX_TICKERS: dict[str, str] = {
    "USDINR": "USDINR=X",
    "EURINR": "EURINR=X",
    "GBPINR": "GBPINR=X",
    "EURUSD": "EURUSD=X",
    "GBPUSD": "GBPUSD=X",
    "USDSGD": "USDSGD=X",
    "USDCAD": "USDCAD=X",
    "AUDUSD": "AUDUSD=X",
}

SERIES_DECIMALS = 2
FX_DECIMALS = 4
START_DATE = "2018-01-01"
OUTPUT_PATH = Path(__file__).resolve().parent.parent / "benchmarks.json"


def load_existing_payload(path: Path) -> dict[str, dict[str, dict[str, float]]]:
    """Load existing benchmark series and FX maps as per-ticker fallback."""
    empty: dict[str, dict[str, dict[str, float]]] = {"series": {}, "fx": {}}
    if not path.exists():
        return empty
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return empty
    if not isinstance(payload, dict):
        return empty
    series = payload.get("series", {})
    fx = payload.get("fx", {})
    return {
        "series": series if isinstance(series, dict) else {},
        "fx": fx if isinstance(fx, dict) else {},
    }


def fetch_monthly_closes(
    ticker: str,
    start: str = START_DATE,
    decimals: int = SERIES_DECIMALS,
) -> dict[str, float]:
    """Download daily adjusted close prices and keep each month's latest close."""
    hist = yf.Ticker(ticker).history(start=start, interval="1d", auto_adjust=True)
    if hist is None or hist.empty or "Close" not in hist.columns:
        return {}

    if hasattr(hist, "sort_index"):
        hist = hist.sort_index()

    closes: dict[str, float] = {}
    for idx, row in hist.iterrows():
        val = row["Close"]
        if val is None or val != val:  # NaN check
            continue
        num = float(val)
        if not math.isfinite(num) or num <= 0:
            continue
        month_key = idx.strftime("%Y-%m")
        closes[month_key] = round(num, decimals)
    return closes


def _fetch_group(
    tickers: dict[str, str],
    existing: dict[str, dict[str, float]],
    decimals: int,
    label: str,
) -> tuple[dict[str, dict[str, float]], int]:
    """Fetch a ticker group with per-ticker fallback to cached payload data."""
    result: dict[str, dict[str, float]] = {}
    fetched_count = 0

    for name, ticker in tickers.items():
        try:
            monthly = fetch_monthly_closes(ticker, decimals=decimals)
        except Exception as exc:  # pragma: no cover - network/yfinance guard
            print(f"[warn] Failed to fetch {label} {name} ({ticker}): {exc}", file=sys.stderr)
            monthly = {}

        if monthly:
            result[name] = dict(sorted(monthly.items()))
            fetched_count += 1
            last_month = max(monthly.keys())
            print(f"[ok] {name} ({ticker}): {len(monthly)} months (through {last_month})")
        elif isinstance(existing.get(name), dict) and existing[name]:
            result[name] = dict(sorted(existing[name].items()))
            print(f"[warn] Kept cached {label} for {name} ({ticker})", file=sys.stderr)
        else:
            print(f"[warn] No {label} data available for {name} ({ticker})", file=sys.stderr)

    return result, fetched_count


def main() -> int:
    existing = load_existing_payload(OUTPUT_PATH)
    series, series_fetched = _fetch_group(
        BENCHMARK_TICKERS, existing["series"], SERIES_DECIMALS, "series"
    )
    fx, fx_fetched = _fetch_group(
        FX_TICKERS, existing["fx"], FX_DECIMALS, "fx"
    )

    total_fetched = series_fetched + fx_fetched
    if total_fetched == 0:
        print("[error] Failed to fetch any benchmark or FX series.", file=sys.stderr)
        return 1

    payload = {
        "updated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "source": "yfinance",
        "series": series,
        "fx": fx,
    }
    rendered = json.dumps(payload, indent=2) + "\n"
    byte_size = len(rendered.encode("utf-8"))
    tmp_path = OUTPUT_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(rendered, encoding="utf-8")
    tmp_path.replace(OUTPUT_PATH)
    print(
        f"[done] Wrote {OUTPUT_PATH} ({byte_size} bytes; "
        f"{series_fetched}/{len(BENCHMARK_TICKERS)} series, "
        f"{fx_fetched}/{len(FX_TICKERS)} fx live updated)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
