"""Experiment (added after the results, 1 Jan 2027): is each recorder's own clock why R1 and R4 differ?

The features photograph each book once a second, using the messages received before that instant by the
recorder's own clock, and a minute's lowest depth (R1) is the smallest of its 60 photos, its spread at the
end (R4) the last. CryptoHFTData receives the same messages some milliseconds after us, so each of their
photos shows the book a little earlier, by the exchange's time, than ours.

This rebuilds one day of both recordings twice, from the same copied files:

  receive   as recorded: the control, so only the clock differs between the two builds
  exchange  every book update's time set to the exchange's (exchange_ts), and each snapshot moved back by
            its recording's median delay (receive time minus exchange time of that day's updates)

and prints R1 and R4 for that day from each build. If the clocks are the reason, R1 and R4 agree (almost)
exactly in the exchange build; whatever disagreement is left there is a difference in the books
themselves. Trades are copied unchanged (R3 already counts them by the exchange's time).

    cd compare
    python clock_experiment.py --ours ~/second-recording/ours --theirs ~/second-recording/theirs-raw \\
        --out ~/second-recording/clock-exp --day 2026-12-19

Only copies are changed; the recordings and the comparison's work folders are only read. Times and counts
only are printed. Each build takes the day before too, so the book is rebuilt by the day's first minute.
"""
import argparse
import json
import os
from datetime import date, timedelta
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")
import polars as pl  # noqa: E402

import rules  # noqa: E402
from fetch_ours import VENUES  # noqa: E402
from run import SERIES, build, read_feats, ticks_from_exchanges  # noqa: E402

TABLES = ("depth", "snapshots", "trades")


def folder(series: str) -> str:
    venue, asset = series.split(".")
    base = asset[: -len("USDT")] if asset.endswith("USDT") else asset[:-3]
    return f"{venue}/{VENUES[venue][0](base)}"


def files(root: Path, table: str, series: str, days: list[date]) -> list[Path]:
    """Files of one table and series for the days: our recording has one per day, the converted
    CryptoHFTData files several, named by time."""
    d = root / table / folder(series)
    return sorted(p for day in days for p in d.glob(f"{day}*.parquet"))


def median_lag_ms(depth_files: list[Path]) -> int:
    """Median of receive time minus exchange time over the updates, streamed: a day of Binance
    futures depth doesn't fit in memory whole (31 Dec 2026: killed at 11.6 GB reading it)."""
    lag = (pl.scan_parquet(depth_files).select((pl.col("timestamp_ms") - pl.col("exchange_ts")).alias("lag"))
           .drop_nulls().select(pl.col("lag").median(), pl.len()))
    try:
        lag = lag.collect(engine="streaming")
    except TypeError:                                    # polars before 1.23
        lag = lag.collect(streaming=True)
    if not lag["len"][0]:
        raise SystemExit(f"no exchange times in {depth_files[:1]}: can't move the book to the exchange's clock")
    return int(lag["lag"][0])


def copy(src: Path, dst: Path, series: list[str], days: list[date], clock: str) -> dict:
    """The day's files of each series, as recorded or on the exchange's clock; {series: delay used}."""
    lags = {}
    for s in series:
        depth = files(src, "depth", s, days)
        if not depth:
            raise SystemExit(f"no depth files for {s} on {days} under {src}")
        lag = median_lag_ms(depth) if clock == "exchange" else 0
        lags[s] = lag
        for table in TABLES:
            for f in files(src, table, s, days):
                out = dst / f.relative_to(src)
                out.parent.mkdir(parents=True, exist_ok=True)
                if clock == "receive":
                    import shutil
                    shutil.copyfile(f, out)              # as recorded: byte for byte
                    continue
                df = pl.scan_parquet(f)                  # streamed, a chunk at a time, in file order
                if table == "depth":
                    df = df.with_columns(pl.coalesce("exchange_ts", "timestamp_ms").alias("timestamp_ms"))
                elif table == "snapshots":
                    df = df.with_columns(pl.col("timestamp_ms") - lag)
                df.sink_parquet(out, maintain_order=True)
        print(f"  copied {s} ({clock} clock)", flush=True)
    return lags


def day_rules(fa, fb, day: date, tick: float | None) -> dict:
    """R1 (and R4, with the tick) over the day's minutes known in both."""
    lo = pl.datetime(day.year, day.month, day.day, time_zone="UTC")
    one = lambda f: f.filter((pl.col("time") > lo) & (pl.col("time") <= lo + pl.duration(days=1)))  # noqa: E731
    fa, fb = one(fa), one(fb)
    both = rules.known_minutes(fa, fb)["both"]
    out = {"minutes": len(both), "R1": rules.r1_depth(fa, fb, both)}
    if tick:
        out["R4"] = rules.r4_spread(fa, fb, both, tick)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ours", required=True, type=Path, help="our recording (fetch_ours.py's folder)")
    ap.add_argument("--theirs", required=True, type=Path, help="CryptoHFTData converted (to_raw.py's folder)")
    ap.add_argument("--out", required=True, type=Path, help="a new folder for the copies and builds")
    ap.add_argument("--day", type=date.fromisoformat, default=date(2026, 12, 19))
    ap.add_argument("--series", nargs="*", default=SERIES)
    ap.add_argument("--workers", type=int, default=2)
    args = ap.parse_args()
    out, day = args.out.expanduser(), args.day
    days = [day - timedelta(days=1), day]
    ticks = ticks_from_exchanges(args.series)
    report = {}
    for clock in ("receive", "exchange"):
        feats = {}
        for who, src in (("ours", args.ours.expanduser()), ("theirs", args.theirs.expanduser())):
            raw, work = out / clock / who / "raw", out / clock / who / "work"
            print(f"{clock} clock, {who}: copying", flush=True)
            lags = copy(src, raw, args.series, days, clock)
            if clock == "exchange":
                print(f"{who}: median delay moved off each snapshot, ms: {lags}", flush=True)
            print(f"{clock} clock, {who}: building", flush=True)
            build(raw, work, args.series, days[0], day, workers=args.workers, export_workers=1,
                  recordings=(args.ours.expanduser(), args.theirs.expanduser()))
            feats[who] = work
        for s in args.series:
            r = day_rules(read_feats(feats["ours"], s, days[0], day), read_feats(feats["theirs"], s, days[0], day),
                          day, ticks.get(s))
            report.setdefault(s, {})[clock] = r
    print(f"\n# Clock experiment, {day}: R1 and R4 with each recorder's clock, then the exchange's\n")
    for s, by in report.items():
        print(f"## {s}")
        for clock in ("receive", "exchange"):
            r = by[clock]
            line = f"  {clock:8} minutes {r['minutes']:5}  R1 {r['R1']['level']:7} {r['R1']['values']}"
            if "R4" in r:
                line += f"\n  {'':8} {'':13}  R4 {r['R4']['level']:7} {r['R4']['values']}"
            print(line)
    (out / "clock_experiment.json").write_text(json.dumps(report, indent=1, default=str))


if __name__ == "__main__":
    main()
