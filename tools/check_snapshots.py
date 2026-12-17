#!/usr/bin/env python3
"""What happens to a rebuilt book right after a snapshot, in the real recordings.

Coinbase and Kraken send no sequence ids. Rebuilding a book by "keep updates whose id is
higher than the snapshot's" can therefore skip updates that arrived after the snapshot:
on Coinbase because the two are stamped by different clocks, on Kraken when both fall in
the same millisecond. This counts how often that happens and how much of it matters.

Only reads the recorder's files. Run:  nice -n 19 ~/collector/venv/bin/python check_snapshots.py
"""
import re
import sys
from bisect import bisect_left
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

DATA = Path(sys.argv[1] if len(sys.argv) > 1 else "~/collector/data").expanduser()
COLS = ["timestamp_ms", "last_update_id", "side", "price", "quantity"]
AFTER = 60_000           # follow the book this long after each snapshot
NAME = re.compile(r"(\d{4}-\d\d-\d\d-\d{6})")


def flushes(folder):
    """[(time saved in ms, path)], oldest first."""
    out = []
    for p in folder.glob("*.parquet"):
        m = NAME.search(p.name)
        if m:
            t = datetime.strptime(m.group(1), "%Y-%m-%d-%H%M%S").replace(tzinfo=timezone.utc)
            out.append((int(t.timestamp() * 1000), p))
    return sorted(out)


def rows_of(path):
    return pq.read_table(path, columns=COLS).to_pylist()


def check(exchange, c):
    base = DATA / "snapshots" / exchange
    for folder in sorted({p.parent for p in base.rglob("*.parquet")}):
        depth = flushes(DATA / "depth" / exchange / folder.relative_to(base))
        saved = [t for t, _ in depth]
        for _, path in flushes(folder):
            snap = rows_of(path)
            if not snap:
                continue
            at, anchor = snap[-1]["timestamp_ms"], snap[-1]["last_update_id"]
            level = {(r["side"], r["price"]): r["quantity"] for r in snap if r["timestamp_ms"] == at}
            rows, i = [], bisect_left(saved, at - 1000)      # names are cut to the second
            while i < len(depth) and (not rows or rows[-1]["timestamp_ms"] <= at + AFTER) and saved[i] < at + 900_000:
                rows += rows_of(depth[i][1])
                i += 1
            c["step backs in receive time"] += sum(b["timestamp_ms"] < a["timestamp_ms"] for a, b in zip(rows, rows[1:]))
            whole = bool(rows) and rows[-1]["timestamp_ms"] >= at + AFTER     # else the next file isn't saved yet
            rows = [r for r in rows if at <= r["timestamp_ms"] <= at + AFTER]
            if not rows:
                c["snapshots with no updates after them"] += 1
                continue
            c["snapshots checked"] += 1
            true, rebuilt, seen = dict(level), dict(level), 0
            for r in rows:
                key = (r["side"], r["price"])
                changes = (true.get(key) or 0) != r["quantity"]
                true[key] = r["quantity"]
                if r["last_update_id"] > anchor:
                    rebuilt[key] = r["quantity"]
                else:
                    seen += 1
                    c["updates skipped"] += 1
                    c["  of these, same millisecond as the snapshot"] += r["last_update_id"] == anchor
                    c["  of these, change the book"] += changes
            c["snapshots with a skipped update"] += seen > 0
            if not whole:
                c["snapshots without a full minute after them"] += 1
                continue
            # Kraken drops its deepest levels without saying so. They are not removed here, so if
            # Kraken ever has skipped updates, this can count a level that is no longer in its book.
            wrong = sum((true[k] or 0) != (rebuilt.get(k) or 0) for k in true)
            c["snapshots still wrong a minute later"] += wrong > 0
            c["  price levels wrong in them"] += wrong


for ex in ("coinbase", "kraken"):
    count = Counter()
    check(ex, count)
    print(f"\n{ex}")
    for k in ("snapshots checked", "snapshots with no updates after them", "snapshots with a skipped update",
              "updates skipped", "  of these, same millisecond as the snapshot", "  of these, change the book",
              "snapshots without a full minute after them", "snapshots still wrong a minute later", "  price levels wrong in them", "step backs in receive time"):
        print(f"  {k:<46}{count[k]:>8}")
