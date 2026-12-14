#!/usr/bin/env python3
"""
Second-by-second gap report for every series in the bucket (or a local copy).

For each series over a time window, measured on the EXCHANGE'S clock where the
feed carries one (so messages that arrive late are not counted as missing):

  available    100% minus outages
  outages      silences after which the stream came back with a fresh
               snapshot, a sequence gap or a reconnect, or that lasted 5+ min:
               real gaps (collector down, connection lost)
  quiet        silences with none of those: the book simply did not change,
               so the exchange sent nothing. Not missing data
  seq gaps     sequence breaks the streamer detected, and counter resets
  snapshots    connects, reconnects and resyncs
  delay        how late messages arrived: median / 99th percentile / worst

Same rules as the daily coverage report the uploader publishes.

Fast and light: reads only the timestamp columns of each Parquet file
(column projection over GCS range reads; nothing is written to disk), many
files in parallel, and keeps only the set of seconds with data. Safe to run
next to the collector.

Run on lob-streamer-v2:
  ~/crypto_lob_streamer_v2/venv/bin/python gap_report.py --since 2026-12-07T13:00
Writes gap_report_silences.csv and gap_report_summary.csv to the current dir.
"""

import argparse
import bisect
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


def read_depth(fs, path, lo_ms, hi_ms):
    """One depth file -> (seconds by our receive clock, seconds by the exchange's
    clock, worst delay ms, sampled delays ms), for rows received in [lo_ms, hi_ms)."""
    names = pq.read_schema(path, filesystem=fs).names
    cols = ["timestamp_ms"] + (["exchange_ts"] if "exchange_ts" in names else [])
    t = pq.read_table(path, columns=cols, filesystem=fs)
    rx = t.column("timestamp_ms")
    keep = pc.and_(pc.greater_equal(rx, lo_ms), pc.less(rx, hi_ms))
    t = t.filter(keep)
    if t.num_rows == 0:
        return set(), set(), None, []
    k = pa.scalar(1000, pa.int64())
    rx = t.column("timestamp_ms")
    rx_s = set(pc.unique(pc.divide(rx, k)).to_pylist())
    if "exchange_ts" not in t.column_names:
        return rx_s, set(), None, []
    ex = t.column("exchange_ts")
    ok = pc.and_(pc.is_valid(ex), pc.greater(ex, 0))
    ex, rx2 = pc.filter(ex, ok), pc.filter(rx, ok)
    if len(ex) == 0:
        return rx_s, set(), None, []
    ex_s = set(pc.unique(pc.divide(ex, k)).to_pylist())
    d = pc.subtract(rx2, ex)
    worst = pc.max(d).as_py()
    step = max(1, len(d) // 500)
    return rx_s, ex_s, worst, d.to_pylist()[::step]


def marker_seconds(fs, paths, lo_ms, hi_ms, event_col=None):
    """Whole seconds of rows in [lo_ms, hi_ms): snapshots, sequence gaps, or
    (event_col='event') connection 'connect' events."""
    out = set()
    for p in paths:
        try:
            cols = ["timestamp_ms"] + ([event_col] if event_col else [])
            d = pq.read_table(p, columns=cols, filesystem=fs).to_pydict()
        except (pa.ArrowInvalid, KeyError, OSError):
            continue
        evs = d.get(event_col) if event_col else None
        for i, ts in enumerate(d["timestamp_ms"]):
            if ts is not None and lo_ms <= ts < hi_ms and (evs is None or evs[i] == "connect"):
                out.add(ts // 1000)
    return out


OUTAGE_MIN_S = 300      # this long with no update is an outage even without a reconnect marker
MARKER_AFTER_S = 60     # a snapshot / sequence gap / reconnect this soon after a silence ends marks an outage


def classify(runs, marks):
    """Split silence runs [(start, end)] into outages (the stream broke and came
    back with a snapshot, sequence gap or reconnect, or >= OUTAGE_MIN_S) and
    quiet stretches (the book did not change, so the exchange sent nothing)."""
    m = sorted(marks)
    out, quiet = [], []
    for a, b in runs:
        i = bisect.bisect_left(m, b - 5)
        marked = i < len(m) and m[i] <= b + MARKER_AFTER_S
        (out if (b - a >= OUTAGE_MIN_S or marked) else quiet).append((a, b))
    return out, quiet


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
    hdr = (f"{'series':16s} {'available':>9s} {'outages':>7s} {'outage s':>8s} {'longest':>8s} "
           f"{'quiet':>6s} {'quiet s':>7s} {'seq gaps':>8s} {'resets':>6s} {'snaps':>5s} "
           f"{'delay p50/p99/max s':>20s} {'clock':>8s}")
    print(hdr)
    print("-" * len(hdr), flush=True)

    silence_rows, summary_rows = [], []
    t0 = time.time()
    with ThreadPoolExecutor(args.threads) as pool:
        for ex, asset in (discover_series(fs, root) or SERIES):
            name = f"{ex}/{asset}"
            depth = list_files(fs, root, f"depth/{name}", since, until)
            trades = list_files(fs, root, f"trades/{name}", since, until)

            rx_have, ex_have, worst, delays = set(), set(), None, []
            for r, e, w, d in pool.map(lambda p: read_depth(fs, p[1], lo_ms, hi_ms), depth):
                rx_have |= r
                ex_have |= e
                delays.extend(d)
                if w is not None:
                    worst = w if worst is None else max(worst, w)
            clock = "exchange" if ex_have else "receive"
            have = ex_have or rx_have
            trade_have = set()
            for r, _, _, _ in pool.map(lambda p: read_depth(fs, p[1], lo_ms, hi_ms), trades):
                trade_have |= r

            seq_gaps = resets = 0
            gap_files = [p for _, p in list_files(fs, root, f"gaps/{name}", since, until)]
            for p in gap_files:
                g = pq.read_table(p, columns=["timestamp_ms", "gap_size"], filesystem=fs).to_pydict()
                for ts, size in zip(g["timestamp_ms"], g["gap_size"]):
                    if lo_ms <= ts < hi_ms:
                        if size is not None and size < 0:
                            resets += 1
                        else:
                            seq_gaps += 1
            snap_files = [p for _, p in list_files(fs, root, f"snapshots/{name}", since, until)]
            snap_s = marker_seconds(fs, snap_files, lo_ms, hi_ms)
            conn_files = [p for _, p in list_files(fs, root, f"connections/{ex}/ALL", since, until)]
            marks = snap_s | marker_seconds(fs, gap_files, lo_ms, hi_ms) | \
                marker_seconds(fs, conn_files, lo_ms, hi_ms, event_col="event")

            silences = runs_missing(have, lo_s, hi_s, args.min_silence)
            outages, quiet = classify(silences, marks)
            trade_gaps = runs_missing(trade_have, lo_s, hi_s, args.min_trade_silence)
            for a, b in outages:
                silence_rows.append((name, "depth", "OUTAGE", utc(a), utc(b), b - a))
            for a, b in quiet:
                silence_rows.append((name, "depth", "quiet", utc(a), utc(b), b - a))
            for a, b in trade_gaps:
                silence_rows.append((name, "trades", "no trades", utc(a), utc(b), b - a))

            if delays:
                delays.sort()
                p50 = statistics.median(delays) / 1000
                p99 = delays[min(len(delays) - 1, int(0.99 * len(delays)))] / 1000
                delay = f"{p50:.2f}/{p99:.2f}/{(worst or 0) / 1000:.1f}"
            else:
                delay = "n/a"
            out_s = sum(b - a for a, b in outages)
            quiet_s = sum(b - a for a, b in quiet)
            longest = max((b - a for a, b in outages), default=0)
            avail = 100.0 * (1 - out_s / total) if total else 0.0
            print(f"{name:16s} {avail:8.3f}% {len(outages):>7d} {out_s:>8d} {longest:>7d}s "
                  f"{len(quiet):>6d} {quiet_s:>7d} {seq_gaps:>8d} {resets:>6d} {len(snap_s):>5d} "
                  f"{delay:>20s} {clock:>8s}", flush=True)
            summary_rows.append((name, f"{avail:.4f}", len(outages), out_s, longest, len(quiet), quiet_s,
                                 len(trade_gaps), seq_gaps, resets, len(snap_s), delay, clock,
                                 len(depth), len(trades)))

    with open("gap_report_silences.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["series", "table", "kind", "start_utc", "end_utc", "seconds"])
        w.writerows(sorted(silence_rows, key=lambda r: (r[3], r[0])))
    with open("gap_report_summary.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["series", "available_pct", "outages", "outage_s", "longest_outage_s",
                    "quiet_stretches", "quiet_s", "trade_gaps", "seq_gaps", "resets", "snapshots",
                    "delay_p50_p99_max_s", "clock", "depth_files", "trade_files"])
        w.writerows(summary_rows)

    # Silences shared by every series at once point at the collector
    # (restart, network), not the exchange.
    by_start = {}
    for name, table, kind, a, b, n in silence_rows:
        if table == "depth" and kind == "OUTAGE":
            by_start.setdefault((a, b), set()).add(name)
    n_series = len(summary_rows)
    shared = [(a, b) for (a, b), names in by_start.items() if n_series > 1 and len(names) == n_series]

    print(f"\nTook {time.time() - t0:.0f}s. Every silence: gap_report_silences.csv; "
          f"table: gap_report_summary.csv")
    if shared:
        print("Outages on ALL series at once (collector side: restart or network):")
        for a, b in sorted(shared):
            print(f"  {a} -> {b} UTC")
    print("\nRead (measured on the exchange's own clock where the feed carries one):\n"
          "  available = 100% minus OUTAGES: the stream broke and came back with a fresh snapshot,\n"
          "    a sequence gap or a reconnect, or went silent for 5+ min. These are real gaps.\n"
          "  quiet = seconds when the book did not change, so the exchange sent nothing. Not missing.\n"
          "  delay = how late messages arrived (receive minus exchange time); late is not lost.\n"
          "  seq gaps = messages lost in transit; resets = exchange restarted its counter.")


if __name__ == "__main__":
    sys.exit(main())
