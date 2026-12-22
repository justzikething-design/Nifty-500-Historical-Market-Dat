# Nifty 500 Historical Market Data

Historical **individual constituent stock** data for technical analysis. This project is not the Nifty 500 index.

## Collection scope
- Constituents: current Nifty 500 list from the official Nifty Indices constituent CSV.
- Source: Upstox Historical Candle Data V3.
- Base interval: 5-minute candles.
- Start: 2022-01-01 (Upstox minute history is available from January 2022).
- Output: local Parquet files partitioned by symbol. Raw candles are not committed to this public repository.

## Important data-use and storage note
Upstox market data is subject to Upstox's API terms. This public repository contains code and documentation only. Do not upload or commit raw Upstox candles, access tokens, or other licensed market data here. Store downloaded data in a private, access-controlled location that your Upstox agreement permits.

## Requirements
Python 3.11+
```bash
pip install -r requirements.txt
export UPSTOX_ACCESS_TOKEN="your-token"
python scripts/fetch_history.py --start 2022-01-01 --max-requests 1800
```

The downloader:
1. Downloads the current Nifty 500 constituent list.
2. Downloads Upstox's complete instrument master and maps each constituent to its NSE equity instrument key.
3. Requests 5-minute candles in date windows no longer than one calendar month (Upstox V3 limit).
4. Resumes from a local SQLite checkpoint and writes per-symbol Parquet files under `data/`.
5. Applies conservative throttling and stops at the request budget so it can be resumed in later runs.

The GitHub Actions workflow automatically restores the previous artifact/checkpoint and continues in conservative 1,800-request batches on a 40-minute schedule. Failed requests are retried in later batches. Raw data stays in Actions artifacts rather than this public repository.

For a local run, continue until all symbol-month jobs are complete:
```bash
python scripts/fetch_history.py --start 2022-01-01 --max-requests 1800 --retry-errors
python scripts/validate_data.py
```

## Data-driven pattern research

Once the full download is marked complete, the workflow runs `scripts/research_patterns.py`. It tests:
- 5-minute EMA trend pullbacks and 15m/1h aligned pullbacks.
- 20-bar Donchian breakouts with relative-volume confirmation.
- 30-minute opening-range breakouts with relative-volume confirmation.
- 2-ATR/RSI extreme mean-reversion events.
- 12-bar trend breakouts with relative-volume confirmation.

Signals are formed only after a 5-minute candle closes; entries use the next bar open; exits are measured after 3, 6 and 12 bars without crossing the NSE session boundary. Results are split into 2022–2024 development and 2025+ out-of-sample periods, with 0/5/10 bps round-trip cost sensitivity. A candidate is surfaced only if it has at least 500 out-of-sample signals, positive average net return at 5 bps, and positive average performance across at least half of represented symbols and months. This is a research screen, not proof of profitability.

## Output
```
data/
  candles/
    RELIANCE.parquet
    HDFCBANK.parquet
  reports/
    coverage.csv
    validation.json
  state.sqlite
```

The dataset is not complete until the validation report confirms coverage for every constituent. Constituents that listed after 2022, changed symbol, were suspended, or lack API history must be explicitly identified; do not fill missing history with invented candles.

## Technical-analysis readiness checks
- Required fields: timestamp, open, high, low, close, volume.
- OHLC consistency, positive prices, non-negative volume.
- Duplicate timestamp detection and chronological ordering.
- Per-stock coverage, empty months, missing sessions, and missing intraday bars reported.
- No look-ahead: derived timeframes must be aggregated from completed 5-minute bars only.
- Corporate actions: Upstox's candle adjustment behavior must be checked before using long-horizon indicators or backtests.

## Derived timeframes
5m data can be resampled to 15m, 30m, 1h, 2h, 4h and daily bars, respecting NSE trading sessions and exchange holidays. Do not aggregate across session boundaries.

## API constraints
Upstox Historical Candle Data V3:
- Minute data available from January 2022.
- 1–15 minute intervals: maximum one-month retrieval range per request.
- Published historical-candle rate limits: 50 requests/second, 500/minute, 2,000 per 30 minutes. This downloader uses a conservative request budget and checkpointing.

See the official documentation:
- https://upstox.com/developer/api-documentation/v3/get-historical-candle-data/
- https://upstox.com/developer/api-documentation/rate-limiting/
