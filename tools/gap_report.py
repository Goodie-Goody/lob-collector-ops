#!/usr/bin/env python3
"""
Second-by-second gap report for the 9 MAIC series, read straight from GCS.

For each series (Binance, Bybit, OKX x BTC, ETH, SOL) over a time window:

  coverage     share of all seconds in the window with >= 1 depth update
  silences     every run of >= --min-silence seconds with no depth update,
               with exact UTC start/end (restarts and stalls show up here)
  trade gaps   runs of >= --min-trade-silence seconds with no trade
  seq gaps     sequence breaks the streamer detected, and counter resets
  snapshots    every snapshot taken (connects, reconnects, resyncs)
  delay        median and 99th percentile of receive time minus exchange
               time, sampled hourly (clock or network trouble shows here)

Fast and light: reads only the timestamp column of each Parquet file
(column projection over GCS range reads; nothing is written to disk), many
files in parallel, and keeps only the set of seconds with data. Safe to run
next to the collector.

Run on lob-streamer-v2:
  ~/crypto_lob_streamer_v2/venv/bin/python gap_report.py --since 2026-12-07T13:00
Writes gap_report_silences.csv and gap_report_summary.csv to the current dir.
"""

import argparse
import csv
import re
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.fs as pafs
import pyarrow.parquet as pq

BUCKET = "crypto-lob-stream-2026-v2"
SERIES = [(ex, a) for ex in ("binance", "bybit") for a in ("BTCUSDT", "ETHUSDT", "SOLUSDT")] + \
         [("okx", a) for a in ("BTC-USDT", "ETH-USDT", "SOL-USDT")]
NAME_TS = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{2})(\d{2})?(\d{2})?\.parquet$")


def name_time(path):
    m = NAME_TS.search(path)
    if not m:
        return None
    day, hh, mm, ss = m.groups()
    return datetime.strptime(f"{day} {hh}:{mm or '00'}:{ss or '00'}",
                             "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)


def discover_series(fs, root):
    """Every exchange/asset that has a depth folder, so the report covers
    whatever the collector is configured to stream."""
    found = []
    try:
        exs = fs.get_file_info(pafs.FileSelector(f"{root}/depth", allow_not_found=True))
    except OSError:
        return []
    for e in sorted(i.path for i in exs if i.type == pafs.FileType.Directory):
        for a in sorted(i.path for i in fs.get_file_info(pafs.FileSelector(e))
                        if i.type == pafs.FileType.Directory):
            found.append((e.rsplit("/", 1)[-1], a.rsplit("/", 1)[-1]))
    return found


def list_files(fs, root, prefix, since, until):
    """Paths under root/prefix whose save time falls in the window (a file
    saved up to 30 min after `until` may still hold earlier data)."""
    try:
        infos = fs.get_file_info(pafs.FileSelector(f"{root}/{prefix}", allow_not_found=True))
    except OSError:
        return []
    out = []
    for i in infos:
        if i.type != pafs.FileType.File:
            continue
        t = name_time(i.path)
        if t and since - timedelta(minutes=30) <= t <= until + timedelta(minutes=30):
            out.append((t, i.path))
    return sorted(out)


def seconds_in(fs, path, lo_ms, hi_ms):
    """Set of whole UTC seconds with at least one row in [lo_ms, hi_ms)."""
    t = pq.read_table(path, columns=["timestamp_ms"], filesystem=fs).column("timestamp_ms")
    t = pc.filter(t, pc.and_(pc.greater_equal(t, lo_ms), pc.less(t, hi_ms)))
    if len(t) == 0:
        return set()
    return set(pc.unique(pc.divide(t, pa.scalar(1000, pa.int64()))).to_pylist())


def delays_in(fs, path):
    """Receive minus exchange time (ms) for rows that carry exchange_ts."""
    try:
        t = pq.read_table(path, columns=["timestamp_ms", "exchange_ts"], filesystem=fs)
    except (pa.ArrowInvalid, KeyError, OSError):
        return []
    d = pc.subtract(t.column("timestamp_ms"), t.column("exchange_ts"))
    d = pc.drop_null(d)
    n = len(d)
    if n == 0:
        return []
    step = max(1, n // 2000)
    return d.to_pylist()[::step]


def runs_missing(have, lo_s, hi_s, min_len):
    """(start, end_exclusive) runs of seconds in [lo_s, hi_s) not in `have`,
    of length >= min_len."""
    runs, start = [], None
    for s in range(lo_s, hi_s):
        if s not in have:
            if start is None:
                start = s
        elif start is not None:
            if s - start >= min_len:
                runs.append((start, s))
            start = None
    if start is not None and hi_s - start >= min_len:
        runs.append((start, hi_s))
    return runs


def utc(s):
    return datetime.fromtimestamp(s, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True, help="UTC start, e.g. 2026-12-07T13:00")
    ap.add_argument("--until", help="UTC end (default: 15 min ago, so unsynced data isn't judged)")
    ap.add_argument("--min-silence", type=int, default=3, help="report depth silences of at least N seconds")
    ap.add_argument("--min-trade-silence", type=int, default=60, help="report trade silences of at least N seconds")
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--local-root", help="read a local copy laid out like the bucket (testing)")
    args = ap.parse_args()

    since = datetime.fromisoformat(args.since).replace(tzinfo=timezone.utc)
    until = (datetime.fromisoformat(args.until).replace(tzinfo=timezone.utc) if args.until
             else datetime.now(timezone.utc) - timedelta(minutes=15))
    lo_s, hi_s = int(since.timestamp()), int(until.timestamp())
    lo_ms, hi_ms = lo_s * 1000, hi_s * 1000
    total = hi_s - lo_s

    if args.local_root:
        fs, root = pafs.LocalFileSystem(), args.local_root.rstrip("/")
    else:
        fs, root = pafs.GcsFileSystem(), BUCKET

    print(f"Window {utc(lo_s)} -> {utc(hi_s)} UTC ({total / 3600:.1f} h); "
          f"depth silences >= {args.min_silence}s, trade silences >= {args.min_trade_silence}s\n", flush=True)
    hdr = (f"{'series':16s} {'coverage':>9s} {'silences':>8s} {'silent s':>8s} {'longest':>8s} "
           f"{'trade gaps':>10s} {'seq gaps':>8s} {'resets':>6s} {'snapshots':>9s} {'delay p50/p99 ms':>17s}")
    print(hdr)
    print("-" * len(hdr), flush=True)

    silence_rows, summary_rows = [], []
    t0 = time.time()
    with ThreadPoolExecutor(args.threads) as pool:
        for ex, asset in (discover_series(fs, root) or SERIES):
            name = f"{ex}/{asset}"
            depth = list_files(fs, root, f"depth/{name}", since, until)
            trades = list_files(fs, root, f"trades/{name}", since, until)

            have = set()
            for s in pool.map(lambda p: seconds_in(fs, p[1], lo_ms, hi_ms), depth):
                have |= s
            trade_have = set()
            for s in pool.map(lambda p: seconds_in(fs, p[1], lo_ms, hi_ms), trades):
                trade_have |= s

            silences = runs_missing(have, lo_s, hi_s, args.min_silence)
            trade_gaps = runs_missing(trade_have, lo_s, hi_s, args.min_trade_silence)
            for a, b in silences:
                silence_rows.append((name, "depth", utc(a), utc(b), b - a))
            for a, b in trade_gaps:
                silence_rows.append((name, "trades", utc(a), utc(b), b - a))

            seq_gaps = resets = 0
            for _, p in list_files(fs, root, f"gaps/{name}", since, until):
                g = pq.read_table(p, columns=["timestamp_ms", "gap_size"], filesystem=fs).to_pydict()
                for ts, size in zip(g["timestamp_ms"], g["gap_size"]):
                    if lo_ms <= ts < hi_ms:
                        if size is not None and size < 0:
                            resets += 1
                        else:
                            seq_gaps += 1

            snaps = [t for t, _ in list_files(fs, root, f"snapshots/{name}", since, until)
                     if since <= t < until]

            hourly = depth[::6]  # ~one file per hour at the 10-minute sync cadence
            delays = []
            for d in pool.map(lambda p: delays_in(fs, p[1]), hourly):
                delays.extend(d)
            if delays:
                delays.sort()
                p50 = statistics.median(delays)
                p99 = delays[min(len(delays) - 1, int(0.99 * len(delays)))]
                delay = f"{p50:.0f}/{p99:.0f}"
            else:
                delay = "n/a"

            coverage = 100.0 * len(have) / total if total else 0.0
            silent = sum(b - a for a, b in silences)
            longest = max((b - a for a, b in silences), default=0)
            print(f"{name:16s} {coverage:8.3f}% {len(silences):>8d} {silent:>8d} {longest:>7d}s "
                  f"{len(trade_gaps):>10d} {seq_gaps:>8d} {resets:>6d} {len(snaps):>9d} {delay:>17s}", flush=True)
            summary_rows.append((name, f"{coverage:.4f}", len(silences), silent, longest,
                                 len(trade_gaps), seq_gaps, resets, len(snaps), delay,
                                 len(depth), len(trades)))

    with open("gap_report_silences.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["series", "table", "start_utc", "end_utc", "seconds"])
        w.writerows(sorted(silence_rows, key=lambda r: (r[2], r[0])))
    with open("gap_report_summary.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["series", "coverage_pct", "depth_silences", "silent_seconds", "longest_s",
                    "trade_gaps", "seq_gaps", "resets", "snapshots", "delay_p50_p99_ms",
                    "depth_files", "trade_files"])
        w.writerows(summary_rows)

    # Silences shared by every series at once point at the collector
    # (restart, network), not the exchange.
    by_start = {}
    for name, table, a, b, n in silence_rows:
        if table == "depth":
            by_start.setdefault((a, b), set()).add(name)
    shared = [(a, b) for (a, b), names in by_start.items() if len(names) == len(SERIES)]

    print(f"\nTook {time.time() - t0:.0f}s. Every silence: gap_report_silences.csv; "
          f"table: gap_report_summary.csv")
    if shared:
        print("Silences on ALL series at once (collector side: restart or network):")
        for a, b in sorted(shared):
            print(f"  {a} -> {b} UTC")
    print("\nRead: coverage = seconds with depth data / all seconds. A silence is a run of "
          "seconds with no depth update; restarts appear here. trade gaps can be normal for "
          "quieter coins. seq gaps = messages lost in transit (the streamer re-snapshotted); "
          "resets = exchange restarted its counter. snapshots = connects and resyncs.")


if __name__ == "__main__":
    sys.exit(main())
