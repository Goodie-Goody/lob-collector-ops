#!/usr/bin/env python3
"""Publish the GCS crypto-lob-stream archive to Hugging Face, one day at a time.

For each UTC day (oldest first) that is in the bucket and not yet on Hugging Face:
  1. download that day's files (plus the first minutes of the next day, which
     hold the day's last rows) to local disk, keeping the bucket's folders;
  2. build and upload the day exactly like the daily uploader on Oracle
     (collector/upload_daily.py: one zstd file per series, coverage CSV, the
     running summary.csv, every file checked on Hugging Face afterwards);
  3. only then, with --delete, delete that day's files from the bucket;
  4. clear the local copy and go on to the next day.
Safe to stop and restart: finished days are recorded in ~/backfill/state.json.

Run on lob-streamer-v2 (same region as the bucket, so reading is free):
  nohup ~/crypto_lob_streamer_v2/venv/bin/python ~/ops/tools/backfill.py \\
      --start 2026-08-20 --end 2026-12-11 --delete > ~/backfill.log 2>&1 &
Needs: ~/backfill/hf_token (the Hugging Face token), google-cloud-storage and
huggingface_hub in the venv, and delete rights on the bucket for --delete.
"""
import argparse
import importlib.util
import json
import shutil
import sys
import time
from datetime import date, timedelta
from pathlib import Path

BUCKET = "crypto-lob-stream-2026-v2"
WORK = Path.home() / "backfill"
SPILL_PREFIX_MINUTES = ("00",)         # next-day files named 00:00-00:59 can hold the day's last rows
HERE = Path(__file__).resolve().parent


def load_uploader():
    spec = importlib.util.spec_from_file_location("upload_daily", HERE.parent / "collector" / "upload_daily.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["upload_daily"] = mod
    spec.loader.exec_module(mod)
    mod.DATA = WORK / "data"
    mod.STAGE = WORK / "stage"
    mod.STATE = WORK / "state.json"
    mod.TOKEN = WORK / "hf_token"
    mod.PUBLISH_EXCHANGES = None
    return mod


def index_bucket(client):
    """{'YYYY-MM-DD': [(name, size, 'HH'), ...]} for every dated Parquet file
    (one listing of the whole bucket, ~1 min)."""
    import re
    pat = re.compile(r"(\d{4}-\d{2}-\d{2})-(\d{2})\d{4}(?:_dup\d+)?\.parquet$")
    idx = {}
    for b in client.list_blobs(BUCKET, fields="items(name,size),nextPageToken", page_size=5000):
        m = pat.search(b.name)
        if m:
            idx.setdefault(m.group(1), []).append((b.name, int(b.size or 0), m.group(2)))
    return idx


def day_blobs(idx, day):
    """(files named <day>-..., files named <next day>-00...)"""
    own = idx.get(day.isoformat(), [])
    spill = [x for x in idx.get((day + timedelta(days=1)).isoformat(), []) if x[2] in SPILL_PREFIX_MINUTES]
    return own, spill


def download(bucket, files, root):
    from concurrent.futures import ThreadPoolExecutor
    root.mkdir(parents=True, exist_ok=True)

    def one(f):
        dest = root / f[0]
        dest.parent.mkdir(parents=True, exist_ok=True)
        bucket.blob(f[0]).download_to_filename(str(dest))
        return f[1]
    with ThreadPoolExecutor(16) as pool:
        return sum(pool.map(one, files))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", type=date.fromisoformat, default=date(2026, 8, 20))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2026, 12, 11))
    ap.add_argument("--delete", action="store_true", help="delete each day from the bucket once it is verified on HF")
    ap.add_argument("--dry-run", action="store_true", help="build the first pending day, upload nothing")
    a = ap.parse_args()

    from google.cloud import storage
    client = storage.Client()
    bucket = client.bucket(BUCKET)
    print("listing the bucket ...", flush=True)
    idx = index_bucket(client)
    print(f"{sum(len(v) for v in idx.values())} files over {len(idx)} days", flush=True)
    up = load_uploader()
    WORK.mkdir(exist_ok=True)
    st = up.load_state()
    if not up.TOKEN.exists() and not a.dry_run:
        sys.exit(f"put the Hugging Face token in {up.TOKEN} first")

    def delete_blobs(client, bucket, names):
        """Delete in batches of 100. Google sometimes answers a batch with a temporary
        503: then that batch is deleted file by file, with retries; a file already
        gone (deleted by the failed batch before it broke) is fine."""
        from google.api_core import exceptions as gex
        transient = (gex.ServiceUnavailable, gex.InternalServerError, gex.TooManyRequests,
                     gex.GatewayTimeout, ConnectionError)
        for i in range(0, len(names), 100):
            chunk = names[i:i + 100]
            try:
                with client.batch():
                    for name in chunk:
                        bucket.delete_blob(name)
                continue
            except Exception as e:  # noqa: BLE001 - fall back to one by one below
                print(f"  delete batch failed ({type(e).__name__}); deleting these {len(chunk)} one by one",
                      flush=True)
            for name in chunk:
                for attempt in range(6):
                    try:
                        bucket.delete_blob(name)
                        break
                    except gex.NotFound:
                        break
                    except transient:
                        if attempt == 5:
                            raise
                        time.sleep(5 * 2 ** attempt)

    def wait_for_nightly_upload():
        """Oracle's nightly upload also rewrites v2/coverage/summary.csv around 00:30 UTC;
        stay out of its way so neither overwrites the other's rows."""
        from datetime import datetime, timezone
        while True:
            now = datetime.now(timezone.utc)
            mins = now.hour * 60 + now.minute
            if not (15 <= mins < 75):
                return
            print(f"{now:%H:%M} UTC: pausing for the nightly upload until 01:15", flush=True)
            time.sleep((75 - mins) * 60)

    day = a.start
    while day <= a.end:
        wait_for_nightly_upload()
        key = day.isoformat()
        if key in st["uploaded"]:
            own, _ = day_blobs(idx, day)
            if a.delete and own:              # uploaded earlier, deletion did not finish
                delete_blobs(client, bucket, [n for n, _, _ in own])
                print(f"{key}: already uploaded; deleted {len(own)} leftover files", flush=True)
            day += timedelta(days=1)
            continue
        t0 = time.time()
        own, spill = day_blobs(idx, day)
        if not own:
            print(f"{key}: nothing in the bucket", flush=True)
            day += timedelta(days=1)
            continue
        shutil.rmtree(up.DATA, ignore_errors=True)
        got = download(bucket, own + spill, up.DATA)
        made, cov = up.build_day(day)
        size = sum(p.stat().st_size for p in made)
        depth = [r for r in cov if r["table"] == "depth"]
        worst = min(depth, key=lambda r: r["available_pct"]) if depth else None
        print(f"{key}: {len(own)} files ({got / 1e9:.2f} GB) -> {len(made)} files ({size / 1e9:.2f} GB), "
              f"{len(cov)} series" + (f", lowest availability {worst['available_pct']}% ({worst['series']})"
                                      if worst else "") + f" [{time.time() - t0:.0f}s]", flush=True)
        if a.dry_run:
            print(f"dry run: built files are in {up.STAGE}; nothing uploaded or deleted")
            return
        sent = up.upload_day(day, made)
        st["uploaded"][key] = {"files": len(made), "bytes": sent, "source_files": len(own)}
        up.save_state(st)
        print(f"{key}: uploaded and verified ({sent / 1e9:.2f} GB)", flush=True)
        if a.delete:                          # spill files belong to the next day; deleted with it
            delete_blobs(client, bucket, [n for n, _, _ in own])
            print(f"{key}: deleted {len(own)} files from gs://{BUCKET}", flush=True)
        shutil.rmtree(up.STAGE, ignore_errors=True)
        shutil.rmtree(up.DATA, ignore_errors=True)
        day += timedelta(days=1)
    print("backfill finished", flush=True)
    print(json.dumps({k: v["bytes"] for k, v in st["uploaded"].items()})[:2000])


if __name__ == "__main__":
    main()
