#!/usr/bin/env python3
"""Resumable Upstox V3 Nifty 500 5-minute historical downloader.

Raw market data is written locally under data/ and must NOT be committed to
this public repository. Set UPSTOX_ACCESS_TOKEN in the environment.
"""
from __future__ import annotations
import argparse, calendar, gzip, json, os, sqlite3, sys, time
from datetime import date, datetime
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
STATE = DATA / "state.sqlite"
NIFTY_URL = "https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv"
MASTER_URL = "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"
API = "https://api.upstox.com/v3/historical-candle"
HEADERS_BASE = {"Accept": "application/json", "User-Agent": "Nifty500HistoricalData/1.0"}

def month_windows(start: date, end: date):
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        last = calendar.monthrange(y, m)[1]
        lo = max(start, date(y, m, 1))
        hi = min(end, date(y, m, last))
        yield lo, hi
        m += 1
        if m == 13:
            y, m = y + 1, 1

def get_universe(session: requests.Session) -> pd.DataFrame:
    r = session.get(NIFTY_URL, timeout=60, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    from io import BytesIO
    df = pd.read_csv(BytesIO(r.content))
    if "Symbol" not in df.columns:
        raise RuntimeError(f"Unexpected Nifty constituents columns: {list(df.columns)}")
    out = df[["Symbol"]].dropna().drop_duplicates()
    out["Symbol"] = out["Symbol"].astype(str).str.strip()
    if len(out) < 490:
        raise RuntimeError(f"Expected approximately 500 constituents; got {len(out)}")
    return out.sort_values("Symbol").reset_index(drop=True)

def get_instrument_map(session: requests.Session) -> dict[str, str]:
    r = session.get(MASTER_URL, timeout=120)
    r.raise_for_status()
    import io
    raw = gzip.decompress(r.content)
    items = json.loads(raw.decode("utf-8"))
    mapping = {}
    for x in items:
        if x.get("segment") == "NSE_EQ" and x.get("instrument_type") in ("EQ", "EQUITY"):
            sym = str(x.get("trading_symbol", "")).strip()
            key = x.get("instrument_key")
            if sym and key:
                mapping[sym] = key
    return mapping

def init_db():
    DATA.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(STATE) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS jobs(
            symbol TEXT NOT NULL, instrument_key TEXT NOT NULL,
            month TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
            rows INTEGER DEFAULT 0, error TEXT, updated_at TEXT,
            PRIMARY KEY(symbol, month))""")

def request_candles(session, token, instrument_key, lo, hi):
    url = (f"{API}/{quote(instrument_key, safe='')}/minutes/5/"
           f"{hi.isoformat()}/{lo.isoformat()}")
    headers = dict(HEADERS_BASE)
    headers["Authorization"] = f"Bearer {token}"
    r = session.get(url, headers=headers, timeout=60)
    if r.status_code == 429:
        raise RuntimeError("HTTP 429 rate limit; stop and resume later")
    r.raise_for_status()
    payload = r.json()
    if payload.get("status") != "success":
        raise RuntimeError(f"Upstox API error: {payload}")
    return payload.get("data", {}).get("candles", [])

def save_month(symbol, month, candles):
    out = DATA / "candles" / symbol
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{month}.parquet"
    cols = ["timestamp", "open", "high", "low", "close", "volume", "oi"]
    if candles:
        df = pd.DataFrame(candles, columns=cols)
        df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
        for c in ["open", "high", "low", "close", "volume", "oi"]:
            df[c] = pd.to_numeric(df[c], errors="coerce")
        df = df.drop_duplicates("timestamp").sort_values("timestamp")
    else:
        df = pd.DataFrame(columns=cols)
    df.to_parquet(path, index=False)
    return len(df)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2022-01-01")
    ap.add_argument("--end", default=date.today().isoformat())
    ap.add_argument("--max-requests", type=int, default=1800,
                    help="Maximum API calls this run; run again to resume.")
    ap.add_argument("--pause", type=float, default=1.1,
                    help="Seconds between requests; respects the 2,000/30-minute ceiling.")
    ap.add_argument("--retry-errors", action="store_true",
                    help="Retry previously failed jobs once in this run.")
    args = ap.parse_args()
    token = os.getenv("UPSTOX_ACCESS_TOKEN")
    if not token:
        sys.exit("Missing UPSTOX_ACCESS_TOKEN environment variable.")
    start, end = date.fromisoformat(args.start), date.fromisoformat(args.end)
    if start < date(2022, 1, 1):
        sys.exit("Upstox 5-minute historical availability begins January 2022.")
    if end < start:
        sys.exit("--end must be on or after --start.")

    init_db()
    if args.retry_errors:
        with sqlite3.connect(STATE) as db:
            db.execute("UPDATE jobs SET status='pending' WHERE status='error'")
            db.commit()
    session = requests.Session()
    universe = get_universe(session)
    mapping = get_instrument_map(session)
    universe["instrument_key"] = universe["Symbol"].map(mapping)
    universe.to_csv(DATA / "nifty500_universe_snapshot.csv", index=False)
    missing = universe[universe.instrument_key.isna()]["Symbol"].tolist()
    matched = universe.dropna(subset=["instrument_key"])

    with sqlite3.connect(STATE) as db:
        for row in matched.itertuples(index=False):
            for lo, hi in month_windows(start, end):
                db.execute("""INSERT OR IGNORE INTO jobs
                    (symbol,instrument_key,month,status) VALUES(?,?,?,'pending')""",
                    (row.Symbol, row.instrument_key, lo.strftime("%Y-%m")))
        db.commit()

    done = 0
    while done < args.max_requests:
        with sqlite3.connect(STATE) as db:
            job = db.execute("""SELECT symbol,instrument_key,month FROM jobs
                WHERE status='pending' ORDER BY month,symbol LIMIT 1""").fetchone()
        if not job:
            break
        symbol, key, month = job
        y, m = map(int, month.split("-"))
        lo = max(start, date(y, m, 1))
        hi = min(end, date(y, m, calendar.monthrange(y, m)[1]))
        try:
            candles = request_candles(session, token, key, lo, hi)
            rows = save_month(symbol, month, candles)
            status, error = "complete", None
        except Exception as exc:
            status, rows, error = "error", 0, str(exc)[:1000]
            if "429" in error or "401" in error or "403" in error:
                with sqlite3.connect(STATE) as db:
                    db.execute("UPDATE jobs SET status='error',error=?,updated_at=? WHERE symbol=? AND month=?",
                               (error, datetime.now().isoformat(), symbol, month))
                raise
        with sqlite3.connect(STATE) as db:
            db.execute("""UPDATE jobs SET status=?,rows=?,error=?,updated_at=?
                WHERE symbol=? AND month=?""",
                (status, rows, error, datetime.now().isoformat(), symbol, month))
            db.commit()
        done += 1
        if done % 50 == 0:
            print(f"Requests this run: {done}/{args.max_requests}; latest {symbol} {month}: {status}, rows={rows}")
        time.sleep(max(0, args.pause))

    with sqlite3.connect(STATE) as db:
        total, complete, failed, pending = db.execute("""SELECT COUNT(*),
            SUM(status='complete'),SUM(status='error'),SUM(status='pending') FROM jobs""").fetchone()
    if (pending or 0) == 0 and (failed or 0) == 0:
        (DATA / "COMPLETE").write_text("All mapped symbol-month requests completed.\\n")
    print(json.dumps({
        "constituents_in_official_file": int(len(universe)),
        "instrument_keys_matched": int(len(matched)),
        "unmatched_symbols": missing,
        "jobs_total": total, "jobs_complete": complete or 0,
        "jobs_failed": failed or 0, "jobs_pending": pending or 0,
        "requests_this_run": done,
        "data_directory": str(DATA.resolve())
    }, indent=2))

if __name__ == "__main__":
    main()
