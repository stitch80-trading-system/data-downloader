#!/usr/bin/env python3
"""
Downloads historical daily OHLCV data for traditional assets via Yahoo Finance.

Usage:
    python download_historical.py [--start 2015-01-01] [--output ./data]

Downloads all instruments defined in instruments.py and saves as CSV files
with a standardized format compatible with the Kafka loader.
"""

import argparse
import os
import sys
from datetime import datetime

import pandas as pd
import yfinance as yf

from instruments import INSTRUMENTS


def download_instrument(ticker: str, hl_coin: str, description: str,
                        start_date: str, output_dir: str) -> dict:
    """Download daily OHLCV for a single instrument."""
    try:
        data = yf.download(ticker, start=start_date, interval="1d", progress=False)

        if data.empty:
            return {"coin": hl_coin, "status": "NO DATA", "rows": 0}

        # yfinance returns MultiIndex columns when downloading single ticker too
        # Flatten if needed
        if isinstance(data.columns, pd.MultiIndex):
            data.columns = data.columns.get_level_values(0)

        # Standardize column names.
        #
        # open_time must be epoch MILLISECONDS. Do not reach for `.astype(int) // 10**6`:
        # that assumes the index is nanosecond-resolution, and pandas >= 2 preserves the
        # source resolution instead. yfinance 1.7 / pandas 3.0 hand back datetime64[s], so
        # that expression silently yields 1420 instead of 1420156800000 — a well-formed CSV
        # full of garbage, reported as "OK". Converting to datetime64[ms] first is correct
        # at any index resolution.
        df = pd.DataFrame({
            "open_time": data.index.astype("datetime64[ms]").astype("int64"),
            "open": data["Open"].astype(str),
            "high": data["High"].astype(str),
            "low": data["Low"].astype(str),
            "close": data["Close"].astype(str),
            "volume": data["Volume"].astype(str),
        })

        # Compute close_time as open_time + 24h - 1ms (daily candle)
        df["close_time"] = df["open_time"] + 86400000 - 1

        # Guard the unit. The failure above was silent, so refuse to write a CSV whose
        # timestamps are not plausible epoch-ms (>= 2000-01-01, < 2100-01-01).
        ot_min, ot_max = int(df["open_time"].min()), int(df["open_time"].max())
        if not (946_684_800_000 <= ot_min <= ot_max < 4_102_444_800_000):
            raise ValueError(
                f"{hl_coin}: open_time is not epoch milliseconds "
                f"(min={ot_min}, max={ot_max}) — check the pandas index resolution"
            )

        # Drop rows with NaN prices
        df = df.dropna(subset=["open", "high", "low", "close"])
        df = df[df["open"] != "nan"]

        # Save CSV
        filename = f"{hl_coin}_1d.csv"
        filepath = os.path.join(output_dir, filename)
        df.to_csv(filepath, index=False)

        earliest = data.index[0].strftime("%Y-%m-%d")
        latest = data.index[-1].strftime("%Y-%m-%d")

        return {
            "coin": hl_coin,
            "status": "OK",
            "rows": len(df),
            "earliest": earliest,
            "latest": latest,
            "file": filename,
        }

    except Exception as e:
        return {"coin": hl_coin, "status": f"ERROR: {e}", "rows": 0}


def main():
    parser = argparse.ArgumentParser(description="Download historical daily OHLCV data")
    parser.add_argument("--start", default="2015-01-01",
                        help="Start date (YYYY-MM-DD), default: 2015-01-01")
    parser.add_argument("--output", default="./data",
                        help="Output directory for CSV files, default: ./data")
    parser.add_argument("--coins", nargs="*", default=None,
                        help="Specific coins to download (e.g., SP500 GOLD AAPL). Downloads all if omitted.")
    args = parser.parse_args()

    os.makedirs(args.output, exist_ok=True)

    # Filter instruments if specific coins requested
    instruments = INSTRUMENTS
    if args.coins:
        coins_set = set(c.upper() for c in args.coins)
        instruments = [i for i in INSTRUMENTS if i["hl_coin"].upper() in coins_set]
        if not instruments:
            print(f"No matching instruments found for: {args.coins}")
            sys.exit(1)

    print(f"Downloading {len(instruments)} instruments (daily, from {args.start})")
    print(f"Output: {os.path.abspath(args.output)}")
    print("-" * 80)
    print(f"{'Coin':<15} {'Category':<12} {'Status':<10} {'Rows':>8} {'Earliest':>12} {'Latest':>12}")
    print("-" * 80)

    results = []
    for inst in instruments:
        result = download_instrument(
            ticker=inst["yfinance"],
            hl_coin=inst["hl_coin"],
            description=inst["description"],
            start_date=args.start,
            output_dir=args.output,
        )
        result["category"] = inst["category"]
        results.append(result)

        earliest = result.get("earliest", "")
        latest = result.get("latest", "")
        print(f"{result['coin']:<15} {inst['category']:<12} {result['status']:<10} "
              f"{result['rows']:>8} {earliest:>12} {latest:>12}")

    # Summary
    print("-" * 80)
    ok_count = sum(1 for r in results if r["status"] == "OK")
    total_rows = sum(r["rows"] for r in results)
    print(f"Downloaded {ok_count}/{len(instruments)} instruments, {total_rows:,} total rows")
    print(f"CSV files saved to: {os.path.abspath(args.output)}/")


if __name__ == "__main__":
    main()
