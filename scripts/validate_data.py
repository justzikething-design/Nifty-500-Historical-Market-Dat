#!/usr/bin/env python3
"""Validate Nifty 500 5-minute Parquet data and report coverage gaps."""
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
        empty_months = []
        parts = []
        for p in files:
            df_month = pd.read_parquet(p)
            if df_month.empty:
                empty_months.append(p.stem)
            else:
                parts.append(df_month)
        if not parts:
            rows.append({"symbol":sym,"files":len(files),"nonempty_months":0,
                         "empty_months":";".join(empty_months),"candles":0,"status":"NO_DATA"})
            issues.append({"symbol":sym,"issue":"NO_DATA"})
            continue
        df = pd.concat(parts, ignore_index=True)
        missing_cols = [c for c in REQUIRED if c not in df.columns]
        if missing_cols:
            issues.append({"symbol":sym,"issue":"MISSING_COLUMNS","columns":missing_cols})
            rows.append({"symbol":sym,"files":len(files),"nonempty_months":len(parts),
                         "empty_months":";".join(empty_months),"candles":len(df),"status":"FAIL"})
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
        status = "PASS" if not any([duplicate_count, invalid_time, invalid_ohlc, bad_volume]) else "FAIL"
        rows.append({
            "symbol":sym,"files":len(files),"nonempty_months":len(parts),
            "empty_months":";".join(empty_months),"candles":len(df),
            "first_timestamp_utc":str(df["timestamp"].min()),
            "last_timestamp_utc":str(df["timestamp"].max()),
            "duplicates":duplicate_count,"invalid_timestamps":invalid_time,
            "invalid_ohlc":invalid_ohlc,"negative_volume":bad_volume,"status":status
        })
        for name, count in [("DUPLICATE_TIMESTAMPS",duplicate_count),
                            ("INVALID_TIMESTAMPS",invalid_time),
                            ("INVALID_OHLC",invalid_ohlc),
                            ("NEGATIVE_VOLUME",bad_volume)]:
            if count:
                issues.append({"symbol":sym,"issue":name,"count":count})
        if empty_months:
            issues.append({"symbol":sym,"issue":"EMPTY_MONTHS","months":empty_months})
    report = pd.DataFrame(rows)
    (DATA / "reports").mkdir(parents=True, exist_ok=True)
    report.to_csv(DATA / "reports" / "coverage.csv", index=False)
    symbols_with_data = int((report.get("candles",pd.Series(dtype=int)) > 0).sum())
    pass_count = int((report.get("status",pd.Series(dtype=str)) == "PASS").sum())
    total_candles = int(report.get("candles",pd.Series(dtype=int)).sum())
    duplicate_total = int(report.get("duplicates",pd.Series(dtype=int)).sum())
    invalid_total = int(report.get("invalid_timestamps",pd.Series(dtype=int)).sum() +
                        report.get("invalid_ohlc",pd.Series(dtype=int)).sum() +
                        report.get("negative_volume",pd.Series(dtype=int)).sum())
    jobs = {}
    state = DATA / "state.sqlite"
    if state.exists():
        with sqlite3.connect(state) as db:
            row = db.execute("""SELECT COUNT(*),SUM(status='complete'),
                SUM(status='error'),SUM(status='pending') FROM jobs""").fetchone()
        jobs = {"jobs_total":row[0],"jobs_complete":row[1] or 0,
                "jobs_failed":row[2] or 0,"jobs_pending":row[3] or 0}
    summary = {
        "constituents_in_snapshot":int(len(universe)),
        "symbols_with_data":symbols_with_data,
        "symbols_passing_basic_integrity":pass_count,
        "total_candles":total_candles,
        "duplicate_timestamps":duplicate_total,
        "invalid_records":invalid_total,
        "symbol_data_coverage_pct":round(100*symbols_with_data/max(1,len(universe)),2),
        "integrity_pass_pct":round(100*pass_count/max(1,len(universe)),2),
        **jobs,
        "issues":issues,
        "technical_analysis_ready":bool(
            symbols_with_data/max(1,len(universe)) >= 0.98 and
            pass_count/max(1,len(universe)) >= 0.98 and
            duplicate_total == 0 and invalid_total == 0
        )
    }
    (DATA / "reports" / "validation.json").write_text(json.dumps(summary,indent=2))
    print(json.dumps(summary,indent=2))
    print("Note: this checks candle integrity and symbol coverage; it does not prove every expected NSE session/bar exists or that corporate actions are adjusted.")
if __name__ == "__main__":
    main()
