"""Which part of raw_diff's row key fails to line up? (added after the results, 1 Jan 2027)

raw_diff.py matched under 1% of Kraken rows and 10% of Bybit rows on (exchange time, side, price, size),
while the books built from them agree in most minutes. So the key, not the data, is suspect: one of its
parts must be stored differently in the two recordings. For one hour of one series this prints:

* how many rows match on the whole key, and on each part left out;
* for rows whose (side, price, size) occurs once in each recording in the hour, the difference
  between the two exchange times (theirs minus ours): the share that are equal, and percentiles;
* in each recording, exchange time minus receive time: near 0 in theirs would mean their
  "exchange time" is a receive time;
* where both carry the exchange's update id (Binance, Bybit), the two exchange times of rows of the
  same message (same id, side, price and size): the exact test of whether they hold the same time.

Only counts, shares and time differences are printed: no price, size or time from either recording.

    python key_check.py --ours ~/second-recording/ours --theirs ~/second-recording/theirs-raw \\
        --day 2026-12-19 --hour 12 --series kraken.ETHUSD bybit_linear.ETHUSDT
"""
import argparse
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")
import polars as pl
from clock_experiment import files

PARTS = ["exchange_ts", "side", "price", "quantity"]


def hour_rows(root: Path, series: str, day: date, hour: int) -> pl.DataFrame:
    fs = files(root, "depth", series, [day - timedelta(days=1), day, day + timedelta(days=1)])
    if not fs:
        raise SystemExit(f"no depth files for {series} around {day} under {root}")
    lo = int(datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc).timestamp() * 1000)
    names = pl.read_parquet_schema(fs[0])
    ids = [c for c in ("first_update_id", "last_update_id") if c in names]
    return (pl.scan_parquet(fs).select("timestamp_ms", *PARTS, *ids).drop_nulls("exchange_ts")
            .filter((pl.col("exchange_ts") >= lo) & (pl.col("exchange_ts") < lo + 3_600_000))
            .collect(engine="streaming"))


def matched(a: pl.DataFrame, b: pl.DataFrame, key: list) -> int:
    """Rows in both on `key`, counted with repeats."""
    ca, cb = a.group_by(key).agg(pl.len().alias("na")), b.group_by(key).agg(pl.len().alias("nb"))
    return ca.join(cb, on=key).select(pl.min_horizontal("na", "nb").sum()).item() or 0


def time_offsets(a: pl.DataFrame, b: pl.DataFrame) -> pl.Series:
    """Theirs minus ours exchange time, for rows whose (side, price, size) occurs once in each."""
    key = ["side", "price", "quantity"]
    once = lambda d: d.filter(pl.len().over(key) == 1).select(*key, "exchange_ts")
    j = once(a).join(once(b), on=key, suffix="_b")
    return (j["exchange_ts_b"] - j["exchange_ts"]).alias("dt")


def same_message_offsets(a: pl.DataFrame, b: pl.DataFrame) -> pl.Series:
    """Theirs minus ours exchange time, for rows of the same message: the same update id, side, price
    and size, where that occurs once in each."""
    key = ["last_update_id", "side", "price", "quantity"]
    if not all("last_update_id" in d.columns for d in (a, b)):
        return pl.Series("dt", [], pl.Int64)
    once = lambda d: d.drop_nulls("last_update_id").filter(pl.len().over(key) == 1).select(*key, "exchange_ts")  # noqa: E731
    j = once(a).join(once(b), on=key, suffix="_b")
    return (j["exchange_ts_b"] - j["exchange_ts"]).alias("dt")


def pct(s: pl.Series) -> str:
    if s.is_empty():
        return "none"
    q = lambda p: s.quantile(p, "nearest")
    return f"p5 {q(0.05)}, median {q(0.5)}, p95 {q(0.95)} ms ({s.len()} rows)"


def report(ours: Path, theirs: Path, series: str, day: date, hour: int):
    a, b = hour_rows(ours, series, day, hour), hour_rows(theirs, series, day, hour)
    print(f"## {series} {day} {hour:02d}:00-{hour + 1:02d}:00 (by exchange time)")
    print(f"  rows: ours {a.height}, theirs {b.height}")
    if not a.height or not b.height:                # an hour missing from one: nothing to match
        print("  not checked: " + " and ".join(w for w, d in (("ours", a), ("theirs", b)) if not d.height)
              + " has no book rows in this hour")
        return
    full = matched(a, b, PARTS)
    print(f"  match on the whole key: {full} ({full / max(a.height, 1):.2%} of ours)")
    for left_out in PARTS:
        key = [p for p in PARTS if p != left_out]
        m = matched(a, b, key)
        print(f"  without {left_out}: {m} ({m / max(a.height, 1):.2%} of ours)")
    dt = time_offsets(a, b)
    if not dt.is_empty():
        print(f"  exchange time, theirs minus ours, rows with a unique (side, price, size): equal in "
              f"{(dt == 0).mean():.2%}; {pct(dt)}")
    same = same_message_offsets(a, b)
    if not same.is_empty():
        print(f"  exchange time, theirs minus ours, rows of the same message (update id): equal in "
              f"{(same == 0).mean():.2%}; {pct(same)}")
    for name, d in (("ours", a), ("theirs", b)):
        lag = d["exchange_ts"] - d["timestamp_ms"]
        print(f"  {name}: exchange time minus receive time: equal in {(lag == 0).mean():.2%}; {pct(lag)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ours", required=True, type=Path)
    ap.add_argument("--theirs", required=True, type=Path)
    ap.add_argument("--day", type=date.fromisoformat, default=date(2026, 12, 19))
    ap.add_argument("--hour", type=int, default=12)
    ap.add_argument("--series", nargs="+", required=True)
    args = ap.parse_args()
    for s in args.series:
        report(args.ours, args.theirs, s, args.day, args.hour)


if __name__ == "__main__":
    main()
