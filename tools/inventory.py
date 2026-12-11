#!/usr/bin/env python3
"""What is in the GCS bucket, what is on Hugging Face, and what is missing.

Lists every object in the bucket(s) and every file in the Hugging Face
dataset, then reports per day and per series (table/exchange/asset):
files, MB, and whether that day is already on Hugging Face. Read-only:
nothing is uploaded, moved or deleted.

Run on lob-streamer-v2 (needs google-cloud-storage, already in the venv):
  ~/crypto_lob_streamer_v2/venv/bin/python inventory.py
  ~/crypto_lob_streamer_v2/venv/bin/python inventory.py --bucket crypto-lob-stream-2026-v2 --bucket OTHER

Writes inventory_by_day.csv (one row per series per day) and prints:
  - the Hugging Face dataset layout (so we can see how it is organised),
  - a month-by-month summary of the bucket,
  - days in the bucket with no matching day on Hugging Face,
  - days where a series has far fewer files than usual (likely gaps).
"""
import argparse
import csv
import json
import re
import sys
import time
import urllib.request
from collections import Counter, defaultdict

HF_REPO = "Goooddy/crypto-lob-stream"
DATE = re.compile(r"(\d{4}-\d{2}(?:-\d{2})?)")


def hf_files(repo):
    """All files in a public HF dataset, via the tree API (follows paging)."""
    url = f"https://huggingface.co/api/datasets/{repo}/tree/main?recursive=true&expand=false"
    out = []
    while url:
        with urllib.request.urlopen(url, timeout=60) as r:
            out += [x for x in json.load(r) if x.get("type") == "file"]
            nxt = re.search(r'<([^>]+)>;\s*rel="next"', r.headers.get("Link", ""))
            url = nxt.group(1) if nxt else None
    return out


def split(name):
    """'depth/binance/BTCUSDT/2026-12-07-130000.parquet' ->
    ('depth/binance/BTCUSDT', '2026-12-07')."""
    parts = name.split("/")
    m = DATE.search(parts[-1])
    return "/".join(parts[:-1]), (m.group(1) if m else None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", action="append", help="default: crypto-lob-stream-2026-v2")
    ap.add_argument("--hf-repo", default=HF_REPO)
    args = ap.parse_args()
    buckets = args.bucket or ["crypto-lob-stream-2026-v2"]

    # ---- Hugging Face
    t0 = time.time()
    try:
        hf = hf_files(args.hf_repo)
    except Exception as e:
        print(f"Could not list Hugging Face ({e}); continuing with the bucket only.")
        hf = []
    hf_days, hf_months = set(), set()
    layout = Counter()
    hf_bytes = 0
    for f in hf:
        series, d = split(f["path"])
        layout[series] += 1
        hf_bytes += f.get("size", 0)
        if d:
            (hf_days if len(d) == 10 else hf_months).add(d)
    print(f"== Hugging Face {args.hf_repo}: {len(hf)} files, {hf_bytes / 1e9:.2f} GB "
          f"({time.time() - t0:.0f}s)")
    for series, n in sorted(layout.items()):
        dates = sorted(d for f in hf for s, d in [split(f["path"])] if s == series and d)
        span = f"{dates[0]} .. {dates[-1]}" if dates else "no dates in names"
        print(f"   {series or '(top level)':40s} {n:5d} files  {span}")

    def on_hf(day):
        return day in hf_days or day[:7] in hf_months

    # ---- Bucket(s)
    from google.cloud import storage
    client = storage.Client()
    rows = defaultdict(lambda: [0, 0])   # (bucket, series, day) -> [files, bytes]
    for b in buckets:
        t0 = time.time()
        n = 0
        try:
            for blob in client.list_blobs(b, fields="items(name,size),nextPageToken", page_size=5000):
                series, d = split(blob.name)
                if not d:
                    continue
                r = rows[(b, series, d[:10])]
                r[0] += 1
                r[1] += int(blob.size or 0)
                n += 1
                if n % 200000 == 0:
                    print(f"   ...{n} objects listed", flush=True)
        except Exception as e:
            print(f"== bucket {b}: could not list ({e.__class__.__name__}: {e})")
            continue
        print(f"== bucket {b}: {n} dated objects ({time.time() - t0:.0f}s)")

    if not rows:
        sys.exit("Nothing listed.")

    # ---- Per-day CSV
    with open("inventory_by_day.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["bucket", "series", "day", "files", "mb", "on_hf"])
        for (b, s, d), (n, by) in sorted(rows.items()):
            w.writerow([b, s, d, n, round(by / 1e6, 2), on_hf(d)])

    # ---- Month summary
    print("\n== By month (all buckets)")
    print(f"   {'month':8s} {'series':>6s} {'days':>5s} {'files':>9s} {'GB':>8s}  on HF")
    months = defaultdict(lambda: [set(), set(), 0, 0])
    for (b, s, d), (n, by) in rows.items():
        m = months[d[:7]]
        m[0].add(s); m[1].add(d); m[2] += n; m[3] += by
    for mo in sorted(months):
        ser, days, n, by = months[mo]
        hf_mark = "yes" if mo in hf_months or any(d.startswith(mo) for d in hf_days) else "no"
        print(f"   {mo:8s} {len(ser):6d} {len(days):5d} {n:9d} {by / 1e9:8.2f}  {hf_mark}")

    # ---- Days missing from HF
    all_days = sorted({d for (_, _, d) in rows})
    missing = [d for d in all_days if not on_hf(d)]
    print(f"\n== Days in the bucket: {len(all_days)} ({all_days[0]} .. {all_days[-1]}); "
          f"not on Hugging Face: {len(missing)}")
    if missing:
        gb = sum(by for (b, s, d), (n, by) in rows.items() if d in set(missing)) / 1e9
        print(f"   {missing[0]} .. {missing[-1]}, {gb:.2f} GB")

    # ---- Thin days: a series with < 50% of its usual daily file count
    per_series = defaultdict(list)
    for (b, s, d), (n, by) in rows.items():
        per_series[(b, s)].append((d, n))
    thin = []
    for (b, s), days in per_series.items():
        counts = sorted(n for _, n in days)
        usual = counts[len(counts) // 2]
        for d, n in days:
            if usual >= 10 and n < usual / 2 and d not in (all_days[0], all_days[-1]):
                thin.append((d, s, n, usual))
    print(f"\n== Thin days (a series with under half its usual file count): {len(thin)}")
    for d, s, n, usual in sorted(thin)[:40]:
        print(f"   {d}  {s:40s} {n:4d} files (usual {usual})")
    if len(thin) > 40:
        print(f"   ... {len(thin) - 40} more in inventory_by_day.csv")
    print("\nPer-day detail: inventory_by_day.csv")


if __name__ == "__main__":
    main()
