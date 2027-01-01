"""Experiment (added after the results, 1 Jan 2027): how much does the clock a book is placed by move R1 and R4?

The features photograph each book once a second, and a minute's lowest depth (R1) is the smallest of its
60 photos, its spread at the end (R4) the last. Export places a book update by the exchange's time
(exchange_ts) where it has one, and a snapshot by its receive time. This rebuilds one day of both
recordings twice, from the same copied files:

  receive   every update placed by its recorder's receive time (exchange_ts set to timestamp_ms);
            snapshots as recorded
  exchange  updates as recorded (so placed by the exchange's time), and each snapshot moved back by its
            recording's median delay that day (receive time minus exchange time of the day's updates)

and prints R1 and R4 for that day from each build. Receive times, and so the order rows are read in,
are the same in both builds: only the clock the book is placed by differs. Trades are copied unchanged
(R3 already counts them by the exchange's time).

As first written (31 Dec) the receive build was a byte copy: as export places updates by exchange_ts
anyway, both builds placed them by the exchange's time, and their equal R1 and R4 said nothing about the
clock (CodeRabbit on #61, 1 Jan 2027). The Kraken disagreement turned out to be to_raw.py taking
CryptoHFTData's receive time for Kraken's own (SECOND_RECORDING.md).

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


def file_day(p: Path) -> date:
    """The day a file's rows are from. Converted files are named by the end of their hour
    (to_raw.hour_file), so the one named midnight holds the last hour of the day before."""
    stem = p.stem
    d = date.fromisoformat(stem[:10])
    return d - timedelta(days=1) if stem[10:] == "-000000" else d


def files(root: Path, table: str, series: str, days: list[date]) -> list[Path]:
    """Files of one table and series holding the days' rows: our recording has one per day, the
    converted CryptoHFTData files one an hour, named by the hour's end."""
    d = root / table / folder(series)
    found = {p for day in days for nearby in (day, day + timedelta(days=1)) for p in d.glob(f"{nearby}*.parquet")}
    return sorted(p for p in found if file_day(p) in days)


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
    """The days' files of each series, with book updates placed by the receive clock, or snapshots
    moved to the exchange's; {series: {day: snapshot delay used}}."""
    import shutil
    lags = {}
    for s in series:
        if not files(src, "depth", s, days):
            raise SystemExit(f"no depth files for {s} on {days} under {src}")
        lags[s] = {d: (median_lag_ms(files(src, "depth", s, [d])) if clock == "exchange" else 0) for d in days}
        for table in TABLES:
            for f in files(src, table, s, days):
                out = dst / f.relative_to(src)
                out.parent.mkdir(parents=True, exist_ok=True)
                df = pl.scan_parquet(f)                  # streamed, a chunk at a time, in file order
                if clock == "receive" and table == "depth":
                    df = df.with_columns(pl.col("timestamp_ms").alias("exchange_ts"))
                elif clock == "exchange" and table == "snapshots":
                    df = df.with_columns(pl.col("timestamp_ms") - lags[s][file_day(f)])
                else:
                    shutil.copyfile(f, out)              # as recorded: byte for byte
                    continue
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
                shown = {k: {str(d): v for d, v in by_day.items()} for k, by_day in lags.items()}
                print(f"{who}: median delay moved off each snapshot, by day, ms: {shown}", flush=True)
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
