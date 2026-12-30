#!/usr/bin/env python3
"""List every known incident in our recording over the comparison window, from the coverage reports
and connection logs that compare/fetch_ours.py downloads. docs/SECOND_RECORDING.md asks for this list
before anything is computed.

    compare/incidents.py --ours ~/second-recording/ours > incidents.md

Prints two Markdown tables:

  connections   every disconnect and reconnect of each recorder group, with its time and reason. A
                connect with no disconnect before it is a start: a restart, a deploy or a reboot
  outages       each series' outages per day (no book message on the exchange's clock), from the
                coverage report: how many, their total and the longest, in seconds
"""
import argparse
import csv
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

from fetch_ours import ASSETS, END, START, VENUES, days


def _utc(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def connections(ours: Path, start=START, end=END, venues=VENUES) -> list[dict]:
    rows = []
    for venue in venues:
        frames = [pl.read_parquet(p) for d in days(start, end)
                  if (p := ours / "connections" / venue / "ALL" / f"{d}.parquet").exists()]
        if not frames:
            continue
        df = pl.concat(frames, how="diagonal_relaxed").sort("timestamp_ms")
        last = {}                                   # per feed: Binance's main and aux are two connections
        for r in df.iter_rows(named=True):
            kind, feed = r["event"], r.get("feed") or ""
            if kind == "connect" and last.get(feed) != "disconnect":
                kind = "start (no disconnect before it)"
            rows.append({"time": _utc(r["timestamp_ms"]), "venue": venue, "feed": feed,
                         "event": kind, "detail": (r.get("detail") or "")[:120]})
            last[feed] = r["event"]
    return sorted(rows, key=lambda r: (r["time"], r["venue"]))


def outages(ours: Path, start=START, end=END, venues=VENUES, assets=ASSETS) -> list[dict]:
    want = {f"depth/{v}/{folder(a)}" for v, (folder, _) in venues.items() for a in assets}
    rows = []
    for d in days(start, end):
        p = ours / "coverage" / f"{d}.csv"
        if not p.exists():
            rows.append({"day": str(d), "series": "(no coverage report)", "outages": "", "outage_s": "",
                         "longest_outage_s": "", "available_pct": ""})
            continue
        seen = set()
        with open(p, newline="") as f:
            for r in csv.DictReader(f):
                if r["series"] in want:
                    seen.add(r["series"])
                if r["series"] in want and r["outages"] not in ("", "0"):
                    rows.append({"day": str(d), "series": r["series"].removeprefix("depth/"), "outages": r["outages"],
                                 "outage_s": r["outage_s"], "longest_outage_s": r["longest_outage_s"],
                                 "available_pct": r["available_pct"]})
        for missing in sorted(want - seen):        # the report leaves out a series with no rows that day
            rows.append({"day": str(d), "series": missing.removeprefix("depth/") + " (not in the coverage report: no rows)",
                         "outages": "", "outage_s": "", "longest_outage_s": "", "available_pct": ""})
    return rows


def table(rows: list[dict]) -> str:
    if not rows:
        return "(none)\n"
    cols = list(rows[0])
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(str(r[c]) for c in cols) + " |" for r in rows]
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ours", required=True, type=Path)
    args = ap.parse_args()
    ours = args.ours.expanduser()
    print(f"### Connections, {START} to {END}\n")
    print(table(connections(ours)))
    print("### Outages (depth, no message on the exchange's clock)\n")
    print(table(outages(ours)))


if __name__ == "__main__":
    main()
