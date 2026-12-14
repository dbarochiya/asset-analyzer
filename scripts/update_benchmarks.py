#!/usr/bin/env python3
"""Fetch monthly market benchmark closes via yfinance and write benchmarks.json."""

from __future__ import annotations

from datetime import datetime, timezone
import json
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
}

START_DATE = "2018-01-01"
OUTPUT_PATH = Path(__file__).resolve().parent.parent / "benchmarks.json"


def load_existing_series(path: Path) -> dict[str, dict[str, float]]:
    """Load existing benchmark series as a fallback if a single ticker fails."""
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        series = payload.get("series", {})
        return series if isinstance(series, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def fetch_monthly_closes(ticker: str, start: str = START_DATE) -> dict[str, float]:
    """Download daily adjusted close prices and keep each month's latest close."""
    hist = yf.Ticker(ticker).history(start=start, interval="1d", auto_adjust=True)
    if hist is None or hist.empty or "Close" not in hist.columns:
        return {}

    closes: dict[str, float] = {}
    for idx, row in hist.iterrows():
        val = row["Close"]
        if val is None or val != val:  # NaN check
            continue
        month_key = idx.strftime("%Y-%m")
        closes[month_key] = round(float(val), 2)
    return closes


def main() -> int:
    existing_series = load_existing_series(OUTPUT_PATH)
    series: dict[str, dict[str, float]] = {}
    fetched_count = 0

    for name, ticker in BENCHMARK_TICKERS.items():
        try:
            monthly = fetch_monthly_closes(ticker)
        except Exception as exc:  # pragma: no cover - network/yfinance guard
            print(f"[warn] Failed to fetch {name} ({ticker}): {exc}", file=sys.stderr)
            monthly = {}

        if monthly:
            series[name] = dict(sorted(monthly.items()))
            fetched_count += 1
            last_month = max(monthly.keys())
            print(f"[ok] {name} ({ticker}): {len(monthly)} months (through {last_month})")
        elif name in existing_series:
            series[name] = existing_series[name]
            print(f"[warn] Kept cached series for {name} ({ticker})", file=sys.stderr)
        else:
            print(f"[warn] No data available for {name} ({ticker})", file=sys.stderr)

    if fetched_count == 0:
        print("[error] Failed to fetch any benchmark series.", file=sys.stderr)
        return 1

    payload = {
        "updated_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "source": "yfinance",
        "series": series,
    }
    OUTPUT_PATH.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"[done] Wrote {OUTPUT_PATH} ({fetched_count}/{len(BENCHMARK_TICKERS)} live series updated)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
