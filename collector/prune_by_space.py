#!/usr/bin/env python3
"""Keep the second recorder's disk from filling: delete the oldest whole days of raw files.

The second recorder (oracle_setup.sh --second) uploads nothing, so nothing else ever deletes
its files. Its copy is only for filling gaps in the main recording, so the newest days are
the ones that matter. Run daily by lob-prune.timer.

Deletes whole days, oldest first, while the raw files take more than the limit. Never deletes
today or yesterday: yesterday's last minutes are in files named after today (flushed just
after midnight), and both may still be needed.

  prune_by_space.py              delete as needed, and say what went
  prune_by_space.py --dry-run    only say what would go

The limit is in GB, from the file `prune_gb` beside this script (default 50).
"""
import argparse
import re
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

APP = Path(__file__).resolve().parent
DATA = APP / "data"
LIMIT_FILE = APP / "prune_gb"
DEFAULT_GB = 50
# the recorder's file names: day, then the time of the flush
NAME = re.compile(r"^(\d{4}-\d{2}-\d{2})-(\d{2})(\d{2})(\d{2})(?:_dup\d+)?\.parquet$")


def limit_bytes():
    try:
        gb = float(LIMIT_FILE.read_text().strip())
    except FileNotFoundError:
        gb = DEFAULT_GB
    if not gb > 0:
        raise SystemExit(f"{LIMIT_FILE}: the limit must be a number of GB above 0")
    return int(gb * 1e9)


def files_by_day(data):
    """{day: [(path, size)]} for the recorder's files; anything else is left alone."""
    days = defaultdict(list)
    for p in data.rglob("*.parquet"):
        m = NAME.match(p.name)
        if m:
            days[date.fromisoformat(m.group(1))].append((p, p.stat().st_size))
    return days


def prune(data, limit, today, dry_run=False):
    """Delete the oldest days until the files fit in `limit` bytes. Returns the days deleted."""
    days = files_by_day(data)
    total = sum(s for fs in days.values() for _, s in fs)
    keep_from = today - timedelta(days=1)
    gone = []
    for day in sorted(days):
        if total <= limit or day >= keep_from:
            break
        size = sum(s for _, s in days[day])
        if not dry_run:
            for p, _ in days[day]:
                p.unlink(missing_ok=True)
        total -= size
        gone.append((day, len(days[day]), size))
    if not dry_run:
        for d in sorted((p for p in data.rglob("*") if p.is_dir()), key=lambda p: len(p.parts), reverse=True):
            try:
                d.rmdir()                  # only empty folders go
            except OSError:
                pass
    return gone, total


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="say what would be deleted, delete nothing")
    args = ap.parse_args()
    limit = limit_bytes()
    today = datetime.now(timezone.utc).date()
    gone, total = prune(DATA, limit, today, args.dry_run)
    verb = "would delete" if args.dry_run else "deleted"
    for day, n, size in gone:
        print(f"{verb} {day}: {n} files, {size / 1e9:.2f} GB")
    print(f"raw files now {total / 1e9:.2f} GB, limit {limit / 1e9:.0f} GB")
    if total > limit:
        # only today and yesterday are left and they are still too big: say so, but delete nothing more
        print("still over the limit: only today and yesterday are left, and they are kept", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
