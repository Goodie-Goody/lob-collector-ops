"""R1 day by day, to see whether a recorder upgrade moved it (added after the results, 2 Jan 2027).

Our recording was made by three recorder versions (lob-collector-ops history): 0.12.x until about 15:00
on 19 Dec, 0.13.0 until about 16:42 on 22 Dec, then 0.14.1. None changed how the receive time or the
exchange's time is recorded for Binance, Bybit or Kraken (the changelog), but if one changed the book,
R1 would move on the day it was installed. This prints R1 for each day of the comparison, from the
comparison's own work folder (nothing is rebuilt), with the recorder each day began on.

    python by_day.py --work ~/second-recording/work --series bybit_linear.ETHUSDT bybit_linear.SOLUSDT

Counts and the rule's own values only.
"""
import argparse
import os
from datetime import date, timedelta
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")
from clock_experiment import day_rules
from run import END, START, read_feats

# lob-collector's recorder, by the commit that put each version on it (the install may be a little later)
RECORDER = [(date(2026, 12, 17), "0.12.x"), (date(2026, 12, 19), "0.12.x, then 0.13.0 from about 15:00"),
            (date(2026, 12, 20), "0.13.0"), (date(2026, 12, 22), "0.13.0, then 0.14.1 from about 16:42"),
            (date(2026, 12, 23), "0.14.1")]


def recorder_on(d: date) -> str:
    return [name for start, name in RECORDER if start <= d][-1]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", required=True, type=Path)
    ap.add_argument("--series", nargs="+", required=True)
    args = ap.parse_args()
    for s in args.series:
        fa, fb = read_feats(args.work / "ours", s), read_feats(args.work / "theirs", s)
        print(f"## {s}")
        d = START
        while d <= END:
            r = day_rules(fa, fb, d, None)
            r1 = r["R1"]
            vals = ", ".join(f"{k} {v}" for k, v in (r1.get("values") or {}).items())
            print(f"  {d} ({recorder_on(d)}): {r['minutes']} minutes; R1 {r1.get('level')}: {vals}")
            d += timedelta(days=1)


if __name__ == "__main__":
    main()
