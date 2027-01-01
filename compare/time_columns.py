"""Which time columns do their order-book files have? (added after the results, 1 Jan 2027)

key_check.py found that on Kraken their "exchange time" equals their receive time in every row, and
that on Binance and Bybit it is 20 to 30 ms earlier than ours, which is Binance's E and Bybit's ts.
to_raw.py takes the first of event_time, transaction_time and received_time that a file fills. This
prints, for one hour of each of their raw order-book files, every column whose name holds "time" or
"ts": its type, how many rows fill it, and its median and 5th and 95th percentile difference from
received_time (in ms). Column names, shares and time differences only.

    python time_columns.py --theirs ~/second-recording/theirs --day 2026-12-19 --hour 12
"""
import argparse
import os
from datetime import date
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")
import polars as pl
from to_raw import to_ms


def time_columns(df: pl.DataFrame) -> list[str]:
    return [c for c in df.columns if "time" in c.lower() or c.lower() in ("ts", "cts", "e", "t")]


def describe(df: pl.DataFrame) -> list[str]:
    out = []
    recv = "received_time" in df.columns
    for c in time_columns(df):
        filled = df.height - df[c].null_count()
        line = f"    {c} ({df[c].dtype}): filled in {filled / max(df.height, 1):.1%}"
        if recv and c != "received_time" and filled and df[c].dtype.is_integer():
            d = df.select((to_ms(c) - to_ms("received_time")).alias("d")).drop_nulls()["d"]
            q = lambda p: int(d.quantile(p, "nearest"))   # noqa: E731
            line += f"; minus received_time: p5 {q(0.05)}, median {q(0.5)}, p95 {q(0.95)} ms"
        out.append(line)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--theirs", required=True, type=Path, help="their raw downloads (cryptohftdata.py's --out)")
    ap.add_argument("--day", type=date.fromisoformat, default=date(2026, 12, 19))
    ap.add_argument("--hour", type=int, default=12)
    args = ap.parse_args()
    found = sorted(args.theirs.glob(f"*/*/*/{args.day.isoformat()}/{args.hour:02d}.parquet"))
    found = [f for f in found if "book" in f.parts[-4].lower() or "depth" in f.parts[-4].lower()]
    if not found:
        raise SystemExit(f"no order-book files for {args.day} {args.hour:02d}:00 under {args.theirs}")
    for f in found:
        df = pl.read_parquet(f)
        exchange, kind, symbol = f.parts[-5], f.parts[-4], f.parts[-3]
        print(f"## {exchange} {kind} {symbol}: {df.height} rows")
        print("\n".join(describe(df)) or "    no time columns")


if __name__ == "__main__":
    main()
