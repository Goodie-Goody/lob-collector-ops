#!/usr/bin/env python3
"""How much disk and memory the raw exchange messages would take: record one group with
keep_raw for a while, into a folder of its own, then report the size of each table per day and
the most memory the process used. Messages wait in memory until each flush (every 120 s), so
keep_raw costs memory as well as disk: compare the peak with the group's memory without it.

Run it on the second recorder, never on lob-collector: it opens its own connections and
writes nothing near the real recording.

  measure_raw.py GROUP OUT_DIR [--seconds 3600]   (at least 3600: one checkpoint interval)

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


def report(found, seconds):
    lines = []
    for table, size in sorted(found.items(), key=lambda kv: -kv[1]):
        lines.append(f"{table:<20} {size / 1e6:10.1f} MB   {size * 86400 / seconds / 1e9:7.2f} GB a day")
    parsed = sum(s for t, s in found.items() if t != "raw")
    if "raw" in found and parsed:
        lines.append(f"raw is {found['raw'] / parsed:.1f} times the parsed tables")
    return lines


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("group")
    ap.add_argument("out_dir", type=Path)
    ap.add_argument("--seconds", type=int, default=3600)
    ap.add_argument("--series", type=Path, default=SERIES)
    ap.add_argument("--live-data", type=Path, default=LIVE_DATA, help=argparse.SUPPRESS)   # for the tests
    args = ap.parse_args()
    groups = json.loads(args.series.read_text())["groups"]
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
    if args.seconds < CHECKPOINT_INTERVAL:
        # the recorder writes a full book every checkpoint interval: a shorter run catches one or
        # none, and scaling that to a day says 144 or 0 where the recorder writes 24
        sys.exit(f"--seconds: at least {CHECKPOINT_INTERVAL}, one checkpoint interval, so the run holds the "
                 "share of checkpoints a day holds")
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
        flush_interval=120,
        max_silence=20,
        checkpoint_interval=CHECKPOINT_INTERVAL,
        maintenance_interval=MAINTENANCE_INTERVAL,
        keep_raw=True,
        log_dir=str(args.out_dir / "logs"),
    ).run()
    took = (stopped[0] if stopped else time.monotonic()) - start
    print(f"{args.group}: recorded for {took / 60:.0f} minutes")
    print(f"  peak memory {peak_mb():.0f} MB (with keep_raw)")
    found = sizes(args.out_dir)
    if not found.get("raw"):
        # a connection log alone is no measurement: the raw table is the one this is for
        sys.exit("no raw messages were written: no exchange connected, or no message came (see the logs folder)")
    for line in report(found, took):
        print("  " + line)


if __name__ == "__main__":
    main()
