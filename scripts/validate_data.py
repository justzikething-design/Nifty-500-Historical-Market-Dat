#!/usr/bin/env python3
"""Validate local Nifty 500 5-minute Parquet data and produce coverage reports."""
import json, sqlite3
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
REQUIRED = ["timestamp", "open", "high", "low", "close", "volume"]

def main():
    universe_file = DATA / "nifty500_universe_snapshot.csv"
    if not universe_file.exists():
        raise SystemExit("Universe snapshot missing. Run fetch_history.py first.")
    universe = pd.read_csv(universe_file)
    rows, issues = [], []
    for sym in universe["Symbol"].astype(str):
        files = sorted((DATA / "candles" / sym).glob("*.parquet"))
        if not files:
            rows.append({"symbol": sym, "files": 0, "candles": 0, "status": "NO_DATA"})
            issues.append({"symbol": sym, "issue": "NO_DATA"})
            continue
        parts = [pd.read_parquet(p) for p in files]
        df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
        missing_cols = [c for c in REQUIRED if c not in df.columns]
        if missing_cols:
            issues.append({"symbol": sym, "issue": "MISSING_COLUMNS", "columns": missing_cols})
            continue
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        duplicate_count = int(df["timestamp"].duplicated().sum())
        invalid_time = int(df["timestamp"].isna().sum())
        invalid_ohlc = int(((df["high"] < df["low"]) |
            (df["high"] < df["open"]) | (df["high"] < df["close"]) |
            (df["low"] > df["open"]) | (df["low"] > df["close"]) |
            (df[["open","high","low","close"]] <= 0).any(axis=1)).sum())
        bad_volume = int((df["volume"] < 0).sum())
        df = df.sort_values("timestamp")
        rows.append({
            "symbol": sym, "files": len(files), "candles": len(df),
            "first_timestamp_utc": str(df["timestamp"].min()),
            "last_timestamp_utc": str(df["timestamp"].max()),
            "duplicates": duplicate_count, "invalid_timestamps": invalid_time,
            "invalid_ohlc": invalid_ohlc, "negative_volume": bad_volume,
            "status": "PASS" if not any([duplicate_count, invalid_time, invalid_ohlc, bad_volume]) else "FAIL"
        })
        for name, count in [("DUPLICATE_TIMESTAMPS", duplicate_count),
                            ("INVALID_TIMESTAMPS", invalid_time),
                            ("INVALID_OHLC", invalid_ohlc),
                            ("NEGATIVE_VOLUME", bad_volume)]:
            if count:
                issues.append({"symbol": sym, "issue": name, "count": count})
    report = pd.DataFrame(rows)
    (DATA / "reports").mkdir(parents=True, exist_ok=True)
    report.to_csv(DATA / "reports" / "coverage.csv", index=False)
    summary = {
        "constituents_in_snapshot": int(len(universe)),
        "symbols_with_data": int((report.get("candles", pd.Series(dtype=int)) > 0).sum()),
        "symbols_passing_basic_integrity": int((report.get("status", pd.Series(dtype=str)) == "PASS").sum()),
        "total_candles": int(report.get("candles", pd.Series(dtype=int)).sum()),
        "issues": issues,
        "technical_analysis_ready": bool(len(report) == 500 and
            (report.get("status", pd.Series(dtype=str)) == "PASS").all() and
            (report.get("candles", pd.Series(dtype=int)) > 0).all())
    }
    with open(DATA / "reports" / "validation.json", "w") as f:
        json.dump(summary, f, indent=2)
    print(json.dumps(summary, indent=2))
    print("Note: this validates basic candle integrity, not corporate-action adjustment, exchange-calendar completeness, or survivorship bias.")

if __name__ == "__main__":
    main()
