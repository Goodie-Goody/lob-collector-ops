#!/usr/bin/env python3
"""How much disk and memory the raw exchange messages would take: record one group with
keep_raw for a while, into a folder of its own, then report the size of each table per day and
the most memory the process used. Messages wait in memory until each flush (every 120 s), so
keep_raw costs memory as well as disk: compare the peak with the group's memory without it.

Run it on the second recorder, never on lob-collector: it opens its own connections and
writes nothing near the real recording.

  measure_raw.py GROUP OUT_DIR [--seconds 3660]   (at least 3660: one checkpoint interval and a minute)

GROUP is a group in collector/series.json (say bybit_b); OUT_DIR must not exist yet.
Delete OUT_DIR afterwards: the files are only for the measurement.
"""
import argparse
import json
import os
import resource
import signal
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
SERIES = HERE.parent / "collector" / "series.json"
LIVE_DATA = Path.home() / "collector" / "data"     # the recording itself: never measured into
# as in collector/run_collector.py, so the measurement writes what the live recorder writes
CHECKPOINT_INTERVAL = 3600
MAINTENANCE_INTERVAL = 900
CHECKPOINT_AT = 10            # the recorder asks for each checkpoint 10 s past the whole interval
CHECKPOINT_TIMEOUT = 30       # and gives the fetch this long
# at least one whole interval, with time for the fetch to finish and be written: wherever the run
# starts, it holds one complete checkpoint
MIN_SECONDS = CHECKPOINT_INTERVAL + 60


def sizes(out):
    """{table: bytes} for the Parquet files under out/, by their top folder."""
    found = {}
    for p in out.rglob("*.parquet"):
        table = p.relative_to(out).parts[0]
        found[table] = found.get(table, 0) + p.stat().st_size
    return found


def peak_mb():
    """The most memory this process has used so far, in MB. VmHWM is this process's own peak;
    ru_maxrss, the fallback where there is no /proc, carries over the peak of whatever started
    the process (it survives exec), so it can read high."""
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024                 # kB
    except OSError:
        pass
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def checkpoint_counts(out) -> dict:
    """{series folder: (checkpoints, bytes)} for each asset's checkpoint files. Counted per asset: when a
    fetch times out the recorder keeps the books that came, so a slot can hold some assets and not
    others, and one count for all would make a partial slot lower the estimate."""
    import pyarrow.parquet as pq
    root = out / "checkpoints"
    per = {}
    for p in root.rglob("*.parquet") if root.is_dir() else []:
        key = p.parent.relative_to(root).as_posix()           # exchange/asset (Kraken's BTC/USD nests)
        slots, size = per.get(key, (set(), 0))
        for ms in pq.read_table(p, columns=["timestamp_ms"]).column("timestamp_ms").to_pylist():
            slots.add((ms // 1000 - CHECKPOINT_AT) // CHECKPOINT_INTERVAL)
        per[key] = (slots, size + p.stat().st_size)
    return {k: (len(s), b) for k, (s, b) in per.items() if s}


def report(found, seconds, checkpoints=None):
    """Each table's size, and per day. Checkpoints aren't a steady rate: a run holds a whole number of
    them, so each asset's day is the size of one of its checkpoints times the checkpoints a day."""
    lines = []
    per_day_cp = 86400 // CHECKPOINT_INTERVAL
    for table, size in sorted(found.items(), key=lambda kv: -kv[1]):
        if table == "checkpoints" and checkpoints:
            day = sum(b / n * per_day_cp for n, b in checkpoints.values())
            counts = sorted({n for n, _ in checkpoints.values()})
            many = f"{counts[0]}-{counts[-1]}" if len(counts) > 1 else f"{counts[0]}"
            note = f"   ({many} per asset in the run, {per_day_cp} a day)"
        else:
            day, note = size * 86400 / seconds, ""
        lines.append(f"{table:<20} {size / 1e6:10.1f} MB   {day / 1e9:7.2f} GB a day{note}")
    parsed = sum(s for t, s in found.items() if t != "raw")
    if "raw" in found and parsed:
        lines.append(f"raw is {found['raw'] / parsed:.1f} times the parsed tables")
    return lines


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("group")
    ap.add_argument("out_dir", type=Path)
    ap.add_argument("--seconds", type=int, default=MIN_SECONDS)
    ap.add_argument("--series", type=Path, default=SERIES)
    ap.add_argument("--live-data", type=Path, default=LIVE_DATA, help=argparse.SUPPRESS)   # for the tests
    args = ap.parse_args()
    config = json.loads(args.series.read_text())
    groups = config["groups"]
    if args.group not in groups:
        sys.exit(f"no group {args.group!r} in {args.series}: one of {', '.join(groups)}")
    # one normalised path for the check and for everything written: checked one way and written
    # another, a quoted '~/raw-test' passed the check and still landed inside the live data
    args.out_dir = out = args.out_dir.expanduser().resolve()
    live = args.live_data.expanduser().resolve()
    if out == live or live in out.parents:
        # the clean-up on a second recorder counts every file in there: measurement files could
        # push real days out
        sys.exit(f"{args.out_dir} is inside the live recording ({live}): give a folder outside it")
    if args.out_dir.exists():
        sys.exit(f"{args.out_dir} already exists: give a new folder, so nothing is mixed up")
    if args.seconds < MIN_SECONDS:
        # the recorder writes a full book at each whole checkpoint interval: a shorter run can hold none
        sys.exit(f"--seconds: at least {MIN_SECONDS}, one checkpoint interval and a minute, so the run holds "
                 "one complete checkpoint wherever it starts")
    args.out_dir.mkdir(parents=True)

    from crypto_lob_stream import LOBStreamer

    # stop the same way systemd does, so the last buffers are written before the sizes are read
    stopped = []                              # when recording stopped: the final flush isn't recording time

    def stop_now():
        stopped.append(time.monotonic())
        os.kill(os.getpid(), signal.SIGTERM)
    stop = threading.Timer(args.seconds, stop_now)
    stop.daemon = True                  # if the recorder stops early, don't wait out the hour
    stop.start()
    start = time.monotonic()                 # the same clock as the stop timer
    LOBStreamer(
        exchanges=groups[args.group],
        output="local",
        output_dir=str(args.out_dir),
        flush_interval=int(config.get("flush_interval", 120)),     # as run_collector.py reads it
        max_silence=20,
        checkpoint_interval=CHECKPOINT_INTERVAL,
        maintenance_interval=MAINTENANCE_INTERVAL,
        keep_raw=True,
        log_dir=str(args.out_dir / "logs"),
    ).run()
    if not stopped:
        # stopped by a signal or Ctrl+C before --seconds: too short a sample to scale to a day
        sys.exit(f"stopped before {args.seconds} s: no measurement (start it again, and let it run)")
    took = stopped[0] - start
    print(f"{args.group}: recorded for {took / 60:.1f} minutes")
    print(f"  peak memory {peak_mb():.0f} MB (with keep_raw)")
    found = sizes(args.out_dir)
    if not found.get("raw"):
        # a connection log alone is no measurement: the raw table is the one this is for
        sys.exit("no raw messages were written: no exchange connected, or no message came (see the logs folder)")
    cps = checkpoint_counts(args.out_dir)
    if not cps:
        sys.exit("no checkpoint was completed in the run: its size per day can't be told (see the logs folder)")
    for line in report(found, took, cps):
        print("  " + line)


if __name__ == "__main__":
    main()
