#!/usr/bin/env python3
"""Download our own recording of the comparison window from the public dataset, in its own layout,
so it goes through the same export and feature build as CryptoHFTData's (docs/SECOND_RECORDING.md).

    compare/fetch_ours.py --out ~/second-recording/ours

Writes {out}/{table}/{venue}/{symbol folder}/{YYYY-MM-DD}.parquet for each series and day, plus the
day's coverage report and connection log, which compare/incidents.py reads. Re-running skips what is
there, and a file cut off half-way is picked up where it stopped. The dataset is public, so no token is
needed, but one is used if set (HF_TOKEN, or a saved `hf auth login`): Hugging Face allows signed-in
users more requests. --workers files download at once (default 4). A file the dataset doesn't have is
listed, not fatal (liquidations, for one, has no file on a day without any).
"""
import argparse
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

REPO = "Goooddy/crypto-lob-stream"
PREFIX = "v2"
START, END = date(2026, 12, 18), date(2026, 12, 26)          # 18 Dec 00:00 to 27 Dec 00:00
WARMUP = timedelta(days=1)   # the day before is read too: a book is rebuilt only from a snapshot, and
                             # without it ours was unknown until the first one (08:39 on 18 Dec, Binance)
ASSETS = ("BTC", "ETH", "SOL")
BOOK = ("depth", "snapshots", "trades")
PERP = ("funding", "open_interest", "liquidations")
VENUES = {                                                   # venue: (symbol folder for an asset, tables)
    "binance_futures": (lambda a: f"{a}USDT", BOOK + PERP),
    "bybit_linear": (lambda a: f"{a}USDT", BOOK + PERP),
    "kraken": (lambda a: f"{a}/USD", BOOK),
}


def days(start: date, end: date):
    d = start
    while d <= end:
        yield d
        d += timedelta(days=1)


def wanted(start=START, end=END, venues=VENUES, assets=ASSETS) -> list[str]:
    """Every path in the dataset (under v2/) the comparison reads."""
    paths = []
    for d in days(start, end):
        paths.append(f"coverage/{d}.csv")
        for venue, (folder, tables) in venues.items():
            paths.append(f"connections/{venue}/ALL/{d}.parquet")
            for a in assets:
                paths += [f"{t}/{venue}/{folder(a)}/{d}.parquet" for t in tables]
    return paths


def fetch(out: Path, paths: list[str], download=None, workers: int = 4) -> dict:
    """download(path in the repo) -> local file, or None if the dataset doesn't have it."""
    if download is None:
        download = _hub_download(out)
    todo = [p for p in paths if not (out / p).exists()]

    def one(p):
        src = download(f"{PREFIX}/{p}")
        if src is None:
            return p, False
        dest = out / p
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(src, dest)                               # whole files only: the download is finished
        return p, True
    with ThreadPoolExecutor(max(1, workers)) as pool:
        done = list(pool.map(one, todo))
    missing = sorted(p for p, ok in done if not ok)
    (out / "missing.json").write_text(json.dumps(missing, indent=1))
    return {"downloaded": sum(ok for _, ok in done), "on_disk": len(paths) - len(todo), "missing": len(missing)}


def _hub_download(out: Path):
    """Each file straight into a work folder under out (no second copy in a cache), then moved."""
    from huggingface_hub import hf_hub_download
    from huggingface_hub.errors import EntryNotFoundError
    work = out / ".download"

    def download(path):
        try:
            return hf_hub_download(REPO, path, repo_type="dataset", local_dir=work)   # a token if one is set
        except EntryNotFoundError:
            return None
    return download


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument("--workers", type=int, default=4, help="files downloaded at once")
    args = ap.parse_args()
    out = args.out.expanduser()
    counts = fetch(out, wanted(START - WARMUP), workers=args.workers)
    print(json.dumps(counts))
    print(f"missing files are listed in {out / 'missing.json'}")


if __name__ == "__main__":
    main()
