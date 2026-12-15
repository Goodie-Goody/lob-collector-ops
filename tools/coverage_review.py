"""How good is the published data? A one-screen review of v2/coverage/summary.csv.

    ~/collector/venv/bin/python ~/ops/tools/coverage_review.py            # whole table
    ~/collector/venv/bin/python ~/ops/tools/coverage_review.py --since 2026-09-01

Separates three things the raw availability number mixes up:
  * outages   - real gaps (the feed stopped and came back with a snapshot or reconnect)
  * partial   - a series that started or stopped part-way through the day
                (e.g. added to the collector that afternoon): not data lost
  * quiet     - the book did not change; not missing
A day is partial only if the series is absent the day before (it started) or after
(it stopped); a late start of a series that exists on both sides counts as an outage.
Prints: days covered, per-exchange quality, the days with real outages, and the
worst series-days. Reads only.
"""

from __future__ import annotations

import argparse
import csv
import statistics as st
from collections import defaultdict
from pathlib import Path

REPO = "Goooddy/crypto-lob-stream"
SUMMARY = "v2/coverage/summary.csv"
TOKEN = Path.home() / "collector" / "hf_token"


def f(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def minutes_of(t):
    """'HH:MM...' or an ISO time -> minutes after midnight; None if unreadable."""
    if not t:
        return None
    t = t.split("T")[-1].split(" ")[-1]
    try:
        h, m = t.split(":")[:2]
        return int(h) * 60 + int(m)
    except ValueError:
        return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default="")
    ap.add_argument("--csv", help="read a local copy instead of the Hub")
    a = ap.parse_args()
    if a.csv:
        path = a.csv
    else:
        from huggingface_hub import hf_hub_download
        tok = TOKEN.read_text().strip() if TOKEN.exists() else None
        path = hf_hub_download(REPO, SUMMARY, repo_type="dataset", token=tok, force_download=True)
    rows = [r for r in csv.DictReader(open(path, newline="", encoding="utf-8")) if r.get("day", "") >= a.since]
    if not rows:
        print("no rows")
        return

    from datetime import date, timedelta
    present = {(r["day"], r.get("series", "")) for r in rows}
    shift = lambda d, k: (date.fromisoformat(d) + timedelta(days=k)).isoformat()  # noqa: E731
    for r in rows:
        s = r.get("series", "")
        r["_exch"] = (s.split("/")[1] if s.startswith(("depth/", "trades/")) else s.split("/")[0]) or "?"
        start, end = minutes_of(r.get("first_utc")), minutes_of(r.get("last_utc"))
        # partial = the series began (absent the day before) or ended (absent the day after) that day;
        # a late start or early end of a series that exists on both sides is an outage, not partial
        began = start is not None and start > 10 and (shift(r["day"], -1), s) not in present
        ended = end is not None and end < 1430 and (shift(r["day"], 1), s) not in present
        r["_partial"] = began or ended
        r["_avail"] = f(r.get("available_pct"), 0.0)
        r["_outages"] = int(f(r.get("outages")))
        r["_out_s"] = f(r.get("outage_s"))
        r["_quiet_s"] = f(r.get("quiet_s"))
        r["_delay"] = f(r.get("delay_max_s"))

    days = sorted({r["day"] for r in rows})
    print(f"{len(rows):,} series-days, {len(days)} days: {days[0]} .. {days[-1]}")
    per_day = defaultdict(list)
    for r in rows:
        per_day[r["day"]].append(r)
    counts = [len(per_day[d]) for d in days]
    print(f"series per day: min {min(counts)}, median {int(st.median(counts))}, max {max(counts)}")

    full = [r for r in rows if not r["_partial"]]
    print(f"\nfull-day series-days: {len(full):,} of {len(rows):,}"
          f" ({len(rows) - len(full):,} partial: series started or stopped mid-day)")
    if full:
        av = [r["_avail"] for r in full]
        print(f"availability on full days: median {st.median(av):.3f}%, "
              f"{sum(x >= 99.9 for x in av) / len(av):.1%} at >= 99.9%, "
              f"{sum(x >= 99 for x in av) / len(av):.1%} at >= 99%, worst {min(av):.3f}%")
        out = [r for r in full if r["_outages"]]
        print(f"series-days with any real outage: {len(out):,} ({len(out) / len(full):.1%}); "
              f"total outage time {sum(r['_out_s'] for r in full) / 3600:.1f} h; "
              f"quiet (book unchanged) {sum(r['_quiet_s'] for r in full) / 3600:.1f} h")

    print("\nper exchange (full days)")
    print(f"  {'exchange':<16}{'series-days':>12}{'median %':>10}{'worst %':>10}{'outages':>9}{'outage h':>10}{'max late s':>11}")
    by_ex = defaultdict(list)
    for r in full:
        by_ex[r["_exch"]].append(r)
    for ex, rs in sorted(by_ex.items()):
        av = [r["_avail"] for r in rs]
        print(f"  {ex:<16}{len(rs):>12}{st.median(av):>10.3f}{min(av):>10.3f}"
              f"{sum(r['_outages'] for r in rs):>9}{sum(r['_out_s'] for r in rs) / 3600:>10.2f}"
              f"{max(r['_delay'] for r in rs):>11.1f}")

    print("\ndays with real outages (full-day series only)")
    for d in days:
        rs = [r for r in per_day[d] if not r["_partial"] and r["_outages"]]
        if rs:
            exs = sorted({r["_exch"] for r in rs})
            print(f"  {d}: {len(rs):>3} series, {sum(r['_out_s'] for r in rs) / 60:>7.1f} min in all, "
                  f"longest {max(f(r.get('longest_outage_s')) for r in rs) / 60:.1f} min; {', '.join(exs)}")

    part = defaultdict(list)
    for r in rows:
        if r["_partial"]:
            part[r["day"]].append(r)
    if part:
        print("\npartial days (series started or stopped mid-day; not outages)")
        for d, rs in sorted(part.items()):
            print(f"  {d}: {len(rs)} series, e.g. {rs[0].get('series')} "
                  f"{rs[0].get('first_utc', '')[-8:]}..{rs[0].get('last_utc', '')[-8:]}")

    print("\nworst 12 full series-days")
    for r in sorted(full, key=lambda r: r["_avail"])[:12]:
        print(f"  {r['day']} {r.get('series', ''):<34} {r['_avail']:>8.3f}%  outages {r['_outages']:>3}, "
              f"longest {f(r.get('longest_outage_s')) / 60:.1f} min")


if __name__ == "__main__":
    main()
