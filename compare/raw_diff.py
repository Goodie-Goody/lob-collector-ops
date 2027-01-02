"""Do the two recordings hold the same book messages? (added after the results, 1 Jan 2027)

The features photograph each book by the exchange's time of its updates (export's event_time), so the
recorders' own clocks don't explain why R1 and R4 differ (the clock experiment). What's left is the
data: either both recordings hold the same updates and the books are built differently from them, or
the updates themselves differ. This compares them row for row, for one series and day:

* rows in each, rows in both (the same exchange time, side, price and size, counted with repeats), and
  rows in one only;
* how often each recording's exchange time goes back in the order the rows were received: export keeps
  event_time from going back, so there the photos move;
* for the minutes whose spread (R4) or depth (R1) differs, and for the others, how many minutes have a
  row in only one recording in their last 100 ms, by the exchange's time.

Only counts are printed: no price, size or time from either recording.

    cd compare
    python raw_diff.py --ours ~/second-recording/ours --theirs ~/second-recording/theirs-raw \\
        --work ~/second-recording/work --day 2026-12-19 --series kraken.ETHUSD
"""
import argparse
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")
import polars as pl  # noqa: E402

import rules  # noqa: E402
from clock_experiment import files  # noqa: E402
from run import read_feats  # noqa: E402

KEY = ["exchange_ts", "side", "price", "quantity"]
WINDOW_MS = 100


def rows(root: Path, series: str, day: date) -> pl.LazyFrame:
    """The day's book updates of one recording, in the order received (file, then row), as
    exchange_ts, side, price, quantity and their place in that order."""
    # the days either side too: converted files are named by the end of the hour they hold
    fs = files(root, "depth", series, [day - timedelta(days=1), day, day + timedelta(days=1)])
    if not fs:
        raise SystemExit(f"no depth files for {series} around {day} under {root}")
    lo = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000)
    return (pl.scan_parquet(fs).select(KEY).drop_nulls("exchange_ts").with_row_index("_at")
            .filter((pl.col("exchange_ts") >= lo) & (pl.col("exchange_ts") < lo + 86_400_000)))


def compare_rows(a: pl.LazyFrame, b: pl.LazyFrame) -> dict:
    """Rows in each, in both (counted with repeats) and in one only."""
    ca = a.group_by(KEY).agg(pl.len().alias("na"))
    cb = b.group_by(KEY).agg(pl.len().alias("nb"))
    j = ca.join(cb, on=KEY, how="full", coalesce=True).with_columns(
        pl.col("na").fill_null(0), pl.col("nb").fill_null(0))
    s = j.select(pl.col("na").sum().alias("ours"), pl.col("nb").sum().alias("theirs"),
                 pl.min_horizontal("na", "nb").sum().alias("both")).collect(engine="streaming")
    out = s.row(0, named=True)
    out["ours_only"], out["theirs_only"] = out["ours"] - out["both"], out["theirs"] - out["both"]
    return out


def goes_back(a: pl.LazyFrame) -> int:
    """Rows whose exchange time is earlier than the latest before them, in the order received."""
    return (a.sort("_at").select((pl.col("exchange_ts") < pl.col("exchange_ts").cum_max().shift(1)).sum())
            .collect(engine="streaming").item() or 0)


def window_minutes(a: pl.LazyFrame, b: pl.LazyFrame, ms: int = WINDOW_MS) -> set:
    """Minutes (by the exchange's time) whose last `ms` ms hold a row in one recording only."""
    late = pl.col("exchange_ts") % 60_000 >= 60_000 - ms
    ca = a.filter(late).group_by(KEY).agg(pl.len().alias("na"))
    cb = b.filter(late).group_by(KEY).agg(pl.len().alias("nb"))
    j = ca.join(cb, on=KEY, how="full", coalesce=True).with_columns(
        pl.col("na").fill_null(0), pl.col("nb").fill_null(0)).filter(pl.col("na") != pl.col("nb"))
    return set(j.select(pl.col("exchange_ts") // 60_000).collect(engine="streaming")["exchange_ts"].to_list())


def differing_minutes(work: Path, series: str, day: date) -> tuple[set, set, set]:
    """(minutes known in both, whose spread differs, whose 2-bp depth differs by over 5%) on the day."""
    fa, fb = read_feats(work / "ours", series, day, day), read_feats(work / "theirs", series, day, day)
    both = rules.known_minutes(fa, fb)["both"]
    s = rules._pair(fa, fb, "book_spread_bps_last", both, extra=("mid_last",))
    wide = set(s.filter((pl.col("book_spread_bps_last") * pl.col("mid_last")
                         - pl.col("book_spread_bps_last_b") * pl.col("mid_last_b")).abs()
                        / pl.col("mid_last") > 1e-9)["minute"].to_list())
    d = rules._pair(fa, fb, "book_depth_2bps_min", both)
    far = set(d.filter(rules.rel_diff(pl.col("book_depth_2bps_min"), pl.col("book_depth_2bps_min_b")) > 0.05)
              ["minute"].to_list())
    return set(both), wide, far


def share(label: str, differs: set, others: set, odd: set):
    if not differs:
        print(f"  {label}: no minutes differ")
        return
    a = len(differs & odd) / len(differs)
    b = len(others & odd) / len(others) if others else float("nan")
    print(f"  {label}: a row in one recording only in the last {WINDOW_MS} ms in {a:.0%} of the "
          f"{len(differs)} minutes that differ, {b:.0%} of the {len(others)} others")


def report(ours: Path, theirs: Path, work: Path | None, series: str, day: date):
    a, b = rows(ours, series, day), rows(theirs, series, day)
    c = compare_rows(a, b)
    print(f"## {series} {day}")
    print(f"  rows: ours {c['ours']}, theirs {c['theirs']}, in both {c['both']} "
          f"({c['both'] / max(c['ours'], 1):.4%} of ours, {c['both'] / max(c['theirs'], 1):.4%} of theirs); "
          f"ours only {c['ours_only']}, theirs only {c['theirs_only']}")
    print(f"  exchange time going back in the order received: ours {goes_back(a)}, theirs {goes_back(b)} rows")
    if work is not None:
        both, wide, far = differing_minutes(work, series, day)
        odd = window_minutes(a, b)
        share("R4 spread", wide, both - wide, odd)
        share("R1 depth", far, both - far, odd)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ours", required=True, type=Path)
    ap.add_argument("--theirs", required=True, type=Path)
    ap.add_argument("--work", type=Path, help="the comparison's work folders, for the minutes that differ")
    ap.add_argument("--day", type=date.fromisoformat, default=date(2026, 12, 19))
    ap.add_argument("--series", nargs="+", required=True)
    args = ap.parse_args()
    for s in args.series:
        report(args.ours.expanduser(), args.theirs.expanduser(), args.work.expanduser() if args.work else None,
               s, args.day)


if __name__ == "__main__":
    main()
