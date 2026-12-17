"""Write v2/manifests/<day>.csv and .sha256 for published days that have none, or
whose list leaves out files that are on the Hub, without downloading data.

The SHA-256 of each file is the one Hugging Face itself keeps for it; the row count
is read from the Parquet footer (a few KB per file). Days whose
.sha256 lists every file are left alone, so it is safe to re-run, e.g. after the backfill adds days.

    ~/collector/venv/bin/python ~/ops/tools/backfill_manifests.py --dry-run
    ~/collector/venv/bin/python ~/ops/tools/backfill_manifests.py
    (uses the token in ~/collector/hf_token)
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
import tempfile
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPO = "Goooddy/crypto-lob-stream"
TOKEN = Path.home() / "collector" / "hf_token"
# Kraken assets are two folders deep (BTC/USD)
DAYFILE = re.compile(r"^v2/(?!coverage/|manifests/)[^/]+/[^/]+/(?:[^/]+/){1,2}(\d{4}-\d{2}-\d{2})\.parquet$")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="list what would be written; upload nothing")
    ap.add_argument("--workers", type=int, default=8)
    args = ap.parse_args()

    import pyarrow.parquet as pq
    from huggingface_hub import CommitOperationAdd, HfApi, HfFileSystem
    tok = TOKEN.read_text().strip()
    api, fs = HfApi(token=tok), HfFileSystem(token=tok)

    print("listing v2/ on the Hub ...", flush=True)
    entries = list(api.list_repo_tree(REPO, path_in_repo="v2", recursive=True, expand=True, repo_type="dataset"))
    have = {Path(e.path).stem for e in entries if e.path.startswith("v2/manifests/") and e.path.endswith(".sha256")}
    listed = lambda d: {x.split("  ", 1)[1] for x in fs.read_text(  # noqa: E731
        f"datasets/{REPO}/v2/manifests/{d}.sha256", encoding="utf-8").splitlines() if x}
    by_day = defaultdict(list)
    for e in entries:
        m = DAYFILE.match(e.path)
        if m:
            by_day[m.group(1)].append(e)
    for d in sorted(have & set(by_day)):
        missing = {e.path for e in by_day[d]} - listed(d)
        if missing:
            print(f"  {d}: {len(missing)} files not in its list, e.g. {min(missing)}")
        else:
            del by_day[d]
    if not by_day:
        print("every published day has a complete manifest")
        return 0
    n = sum(len(v) for v in by_day.values())
    print(f"{len(by_day)} days without a complete manifest ({min(by_day)} .. {max(by_day)}), {n:,} files")
    nolfs = [e.path for v in by_day.values() for e in v if not getattr(getattr(e, "lfs", None), "sha256", None)]
    print(f"files the Hub gives a SHA-256 for: {n - len(nolfs):,} of {n:,}"
          + (f"  (missing e.g. {nolfs[:2]})" if nolfs else "  (all)"))
    if args.dry_run:
        for d in sorted(by_day):
            print(f"  {d}: {len(by_day[d])} files")
        return 0

    def rows(e):
        with fs.open(f"datasets/{REPO}/{e.path}", "rb") as fh:
            return e.path, pq.read_metadata(fh).num_rows

    files = [e for v in by_day.values() for e in v]
    with ThreadPoolExecutor(args.workers) as ex:
        nrows = {}
        for i, (p, r) in enumerate(ex.map(rows, files), 1):
            nrows[p] = r
            if i % 250 == 0:
                print(f"  footers read: {i:,}/{n:,}", flush=True)

    ops, skipped = [], []
    with tempfile.TemporaryDirectory() as tmp:
        for d in sorted(by_day):
            out = []
            for e in sorted(by_day[d], key=lambda e: e.path):
                sha = getattr(getattr(e, "lfs", None), "sha256", None)
                if not sha:
                    skipped.append(e.path)       # never write a hash we did not get from the Hub
                    continue
                out.append((e.path, e.size, nrows[e.path], sha))
            if not out:
                continue
            c, s = Path(tmp) / f"{d}.csv", Path(tmp) / f"{d}.sha256"
            with open(c, "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["path", "bytes", "rows", "sha256"])
                w.writerows(out)
            s.write_text("".join(f"{sha}  {p}\n" for p, _, _, sha in out), encoding="utf-8")
            ops += [CommitOperationAdd(f"v2/manifests/{d}.csv", str(c)),
                    CommitOperationAdd(f"v2/manifests/{d}.sha256", str(s))]
        if skipped:
            print(f"WARNING: {len(skipped)} files had no SHA-256 from the Hub and are left out, e.g. {skipped[:3]}")
        api.create_commit(REPO, operations=ops, repo_type="dataset",
                          commit_message=f"v2: manifests for {len(ops) // 2} earlier days (hashes as stored by the Hub)")
    print(f"uploaded manifests for {len(ops) // 2} days")
    return 0


if __name__ == "__main__":
    sys.exit(main())
