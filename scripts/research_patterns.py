#!/usr/bin/env python3
"""Data-driven, no-look-ahead event study on Nifty 500 5-minute candles.

Signals are evaluated at a completed 5-minute bar close. Entries use the next
bar open and exits use a same-session future close. Results are split into
development (2022-2024) and out-of-sample (2025 onward), with cost sensitivity.
"""
from __future__ import annotations
import json
from pathlib import Path
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
OUT = DATA / "research"
HORIZONS = (3, 6, 12)
COSTS_BPS = (0.0, 5.0, 10.0)

def rsi(close: pd.Series, n: int = 14) -> pd.Series:
    delta = close.diff()
    up = delta.clip(lower=0).ewm(alpha=1/n, adjust=False, min_periods=n).mean()
    down = (-delta.clip(upper=0)).ewm(alpha=1/n, adjust=False, min_periods=n).mean()
    rs = up / down.replace(0, np.nan)
    return 100 - 100 / (1 + rs)

def load_symbol(path: Path) -> pd.DataFrame:
    files = sorted(path.glob("*.parquet"))
    if not files:
        return pd.DataFrame()
    df = pd.concat([pd.read_parquet(p) for p in files], ignore_index=True)
    needed = ["timestamp", "open", "high", "low", "close", "volume"]
    if any(c not in df.columns for c in needed):
        return pd.DataFrame()
    df = df[needed].copy()
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df = df.dropna(subset=["timestamp", "open", "high", "low", "close"])
    df = df.drop_duplicates("timestamp").sort_values("timestamp")
    df["local_time"] = df["timestamp"].dt.tz_convert("Asia/Kolkata")
    df["session_date"] = df["local_time"].dt.date
    tm = df["local_time"].dt.strftime("%H:%M")
    df = df[(tm >= "09:15") & (tm <= "15:25")].copy()
    if df.empty:
        return df
    df["symbol"] = path.name
    return df.reset_index(drop=True)

def build_events(df: pd.DataFrame) -> pd.DataFrame:
    c, h, l, o, v = (df[x].astype(float) for x in ("close", "high", "low", "open", "volume"))
    prev_c = c.shift(1)
    tr = pd.concat([(h-l), (h-prev_c).abs(), (l-prev_c).abs()], axis=1).max(axis=1)
    df["atr14"] = tr.rolling(14, min_periods=14).mean()
    df["ema20"] = c.ewm(span=20, adjust=False, min_periods=20).mean()
    df["ema50"] = c.ewm(span=50, adjust=False, min_periods=50).mean()
    df["rsi14"] = rsi(c)
    df["vol_ratio"] = v / v.shift(1).rolling(20, min_periods=10).median().replace(0, np.nan)
    df["prior_high20"] = h.shift(1).rolling(20, min_periods=20).max()
    df["prior_low20"] = l.shift(1).rolling(20, min_periods=20).min()
    df["prior_high12"] = h.shift(1).rolling(12, min_periods=12).max()
    df["prior_low12"] = l.shift(1).rolling(12, min_periods=12).min()
    df["z_atr"] = (c - df["ema20"]) / df["atr14"].replace(0, np.nan)

    # Completed higher-timeframe trends. Each 5m bar sees only the prior
    # completed 15m/60m block, avoiding partial-bar look-ahead.
    df["bar_in_day"] = df.groupby("session_date", sort=False).cumcount()
    df["block15"] = df["bar_in_day"] // 3
    df["block60"] = df["bar_in_day"] // 12
    g15 = df.groupby(["session_date", "block15"], sort=True).agg(close=("close", "last"))
    e15_fast = g15["close"].ewm(span=20, adjust=False, min_periods=20).mean()
    e15_slow = g15["close"].ewm(span=50, adjust=False, min_periods=50).mean()
    g15["trend15_up"] = (e15_fast > e15_slow).shift(1)
    df = df.join(g15["trend15_up"], on=["session_date", "block15"])
    g60 = df[df["block60"] < 6].groupby(["session_date", "block60"], sort=True).agg(close=("close", "last"))
    e60_fast = g60["close"].ewm(span=8, adjust=False, min_periods=8).mean()
    e60_slow = g60["close"].ewm(span=21, adjust=False, min_periods=21).mean()
    g60["trend60_up"] = (e60_fast > e60_slow).shift(1)
    df = df.join(g60["trend60_up"], on=["session_date", "block60"])

    # Opening range: first six 5-minute bars (09:15-09:45), known only after 09:45.
    first = df.groupby("session_date", sort=False).head(6)
    opening = first.groupby("session_date").agg(or_high=("high", "max"), or_low=("low", "min"))
    df = df.join(opening, on="session_date")
    after_or = df["local_time"].dt.strftime("%H:%M") >= "09:45"

    uptrend = df["ema20"] > df["ema50"]
    downtrend = df["ema20"] < df["ema50"]
    mtf_up = df["trend15_up"].fillna(False) & df["trend60_up"].fillna(False)
    mtf_down = (~df["trend15_up"].fillna(True)) & (~df["trend60_up"].fillna(True))
    bullish = c > o
    bearish = c < o
    near_ema_long = (l <= df["ema20"] + 0.15*df["atr14"]) & (l >= df["ema20"] - 0.60*df["atr14"])
    near_ema_short = (h >= df["ema20"] - 0.15*df["atr14"]) & (h <= df["ema20"] + 0.60*df["atr14"])

    raw = {
        ("ema_pullback", "long"): uptrend & near_ema_long & (c > df["ema20"]) & bullish,
        ("ema_pullback", "short"): downtrend & near_ema_short & (c < df["ema20"]) & bearish,
        ("donchian20_volume", "long"): (c > df["prior_high20"]) & (df["vol_ratio"] >= 1.2),
        ("donchian20_volume", "short"): (c < df["prior_low20"]) & (df["vol_ratio"] >= 1.2),
        ("mean_reversion_2atr", "long"): (df["z_atr"] <= -2.0) & (df["rsi14"] <= 30),
        ("mean_reversion_2atr", "short"): (df["z_atr"] >= 2.0) & (df["rsi14"] >= 70),
        ("orb30_volume", "long"): after_or & (c > df["or_high"]) & (df["vol_ratio"] >= 1.2),
        ("orb30_volume", "short"): after_or & (c < df["or_low"]) & (df["vol_ratio"] >= 1.2),
        ("trend_break12_volume", "long"): uptrend & (c > df["prior_high12"]) & (df["vol_ratio"] >= 1.2),
        ("trend_break12_volume", "short"): downtrend & (c < df["prior_low12"]) & (df["vol_ratio"] >= 1.2),
        ("mtf_pullback_15m_1h", "long"): uptrend & mtf_up & near_ema_long & (c > df["ema20"]) & bullish,
        ("mtf_pullback_15m_1h", "short"): downtrend & mtf_down & near_ema_short & (c < df["ema20"]) & bearish,
    }

    # Only the first opening-range break in each direction per session is an event.
    for key in (("orb30_volume", "long"), ("orb30_volume", "short")):
        s = raw[key].fillna(False)
        raw[key] = s & (s.groupby(df["session_date"]).cumsum() == 1)

    entry = df.groupby("session_date", sort=False)["open"].shift(-1)
    events = []
    base_cols = ["symbol", "timestamp", "session_date", "local_time"]
    for (strategy, side), signal in raw.items():
        mask = signal.fillna(False) & entry.notna()
        if not mask.any():
            continue
        ix = np.flatnonzero(mask.to_numpy())
        part = df.iloc[ix][base_cols].copy()
        part["strategy"] = strategy
        part["side"] = side
        part["entry"] = entry.iloc[ix].to_numpy()
        direction = 1.0 if side == "long" else -1.0
        for horizon in HORIZONS:
            exit_price = df.groupby("session_date", sort=False)["close"].shift(-horizon)
            ep = part["entry"].to_numpy(dtype=float)
            xp = exit_price.iloc[ix].to_numpy(dtype=float)
            ret = direction * (xp / ep - 1.0) * 10000.0
            part[f"gross_bps_{horizon}"] = ret
        events.append(part)
    if not events:
        return pd.DataFrame()
    out = pd.concat(events, ignore_index=True)
    out = out.replace([np.inf, -np.inf], np.nan)
    out = out.dropna(subset=[f"gross_bps_{HORIZONS[-1]}"])
    out["year"] = pd.to_datetime(out["timestamp"], utc=True).dt.year
    out["month"] = pd.to_datetime(out["timestamp"], utc=True).dt.strftime("%Y-%m")
    out["period"] = np.where(out["year"] <= 2024, "development_2022_2024", "out_of_sample_2025_plus")
    return out

def profit_factor(x: pd.Series) -> float:
    gains = x[x > 0].sum()
    losses = -x[x < 0].sum()
    return float(gains / losses) if losses > 0 else (float("inf") if gains > 0 else np.nan)

def main():
    candle_root = DATA / "candles"
    if not candle_root.exists():
        raise SystemExit("No candle directory found.")
    event_parts = []
    symbols = sorted(p for p in candle_root.iterdir() if p.is_dir())
    for n, path in enumerate(symbols, 1):
        df = load_symbol(path)
        if df.empty:
            continue
        ev = build_events(df)
        if not ev.empty:
            event_parts.append(ev)
        if n % 50 == 0:
            print(f"Processed {n}/{len(symbols)} symbols; event groups={len(event_parts)}")
    if not event_parts:
        raise SystemExit("No valid strategy events found.")
    events = pd.concat(event_parts, ignore_index=True)
    OUT.mkdir(parents=True, exist_ok=True)
    events.to_parquet(OUT / "pattern_events.parquet", index=False)

    summaries = []
    symbol_rows = []
    month_rows = []
    for horizon in HORIZONS:
        gross_col = f"gross_bps_{horizon}"
        for cost in COSTS_BPS:
            events["net_bps"] = events[gross_col] - cost
            group_cols = ["strategy", "side", "period"]
            for keys, g in events.groupby(group_cols, sort=True):
                x = g["net_bps"].dropna()
                if len(x) == 0:
                    continue
                symbols_positive = int((g.groupby("symbol")["net_bps"].mean() > 0).sum())
                symbol_count = int(g["symbol"].nunique())
                months_positive = int((g.groupby("month")["net_bps"].mean() > 0).sum())
                month_count = int(g["month"].nunique())
                summaries.append({
                    "strategy": keys[0], "side": keys[1], "period": keys[2],
                    "horizon_bars": horizon, "cost_bps_round_trip": cost,
                    "signals": int(len(x)), "symbols": symbol_count,
                    "win_rate": float((x > 0).mean()),
                    "mean_net_bps": float(x.mean()), "median_net_bps": float(x.median()),
                    "profit_factor": profit_factor(x),
                    "positive_symbols": symbols_positive,
                    "positive_symbol_share": symbols_positive / symbol_count if symbol_count else np.nan,
                    "positive_months": months_positive,
                    "positive_month_share": months_positive / month_count if month_count else np.nan,
                })
                sg = g.groupby("symbol")["net_bps"].agg(["count", "mean", "median"])
                for sym, row in sg.iterrows():
                    symbol_rows.append({"strategy":keys[0],"side":keys[1],"period":keys[2],
                        "horizon_bars":horizon,"cost_bps_round_trip":cost,"symbol":sym,
                        "signals":int(row["count"]),"mean_net_bps":float(row["mean"])})
                mg = g.groupby("month")["net_bps"].agg(["count", "mean"])
                for month, row in mg.iterrows():
                    month_rows.append({"strategy":keys[0],"side":keys[1],"period":keys[2],
                        "horizon_bars":horizon,"cost_bps_round_trip":cost,"month":month,
                        "signals":int(row["count"]),"mean_net_bps":float(row["mean"])})
    summary = pd.DataFrame(summaries).sort_values(
        ["period","cost_bps_round_trip","horizon_bars","mean_net_bps"],
        ascending=[True,True,True,False])
    summary.to_csv(OUT / "pattern_summary.csv", index=False)
    pd.DataFrame(symbol_rows).to_csv(OUT / "symbol_robustness.csv", index=False)
    pd.DataFrame(month_rows).to_csv(OUT / "monthly_robustness.csv", index=False)

    # Candidate screen is deliberately strict and only uses out-of-sample, 5 bps cost.
    candidates = summary[
        (summary["period"] == "out_of_sample_2025_plus") &
        (summary["cost_bps_round_trip"] == 5.0) &
        (summary["signals"] >= 500) &
        (summary["mean_net_bps"] > 0) &
        (summary["positive_symbol_share"] >= 0.50) &
        (summary["positive_month_share"] >= 0.50)
    ].sort_values(["mean_net_bps","profit_factor"], ascending=False)
    candidates.to_csv(OUT / "candidates_to_investigate.csv", index=False)
    meta = {
        "symbols_processed": len(symbols),
        "symbols_with_events": int(events["symbol"].nunique()),
        "event_rows": int(len(events)),
        "periods": sorted(events["period"].unique().tolist()),
        "horizons_bars": list(HORIZONS),
        "costs_bps_round_trip": list(COSTS_BPS),
        "candidate_screen": "OOS only; >=500 signals; positive mean after 5 bps round-trip; >=50% positive symbols and months",
        "lookahead_controls": [
            "signals use only completed current-bar values",
            "entry at next 5-minute bar open",
            "exit after 3/6/12 bars within the same NSE session",
            "opening range uses first six completed bars and triggers only from 09:45"
        ],
        "limitations": [
            "current Nifty 500 constituent universe is not historical membership",
            "corporate-action adjustment and symbol history require separate verification",
            "costs are sensitivity assumptions, not broker-specific execution costs",
            "no slippage, queue position, partial fills, or market impact simulation"
        ]
    }
    (OUT / "research_metadata.json").write_text(json.dumps(meta, indent=2))
    print(json.dumps(meta, indent=2))
    print("\nTop out-of-sample candidates at 5 bps round-trip cost:")
    print(candidates.head(20).to_string(index=False))

if __name__ == "__main__":
    main()
