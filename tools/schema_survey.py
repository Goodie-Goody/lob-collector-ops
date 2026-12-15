"""Which column sets do the published Parquet files have? (for the Dataset Viewer)

The Hugging Face viewer shows one config only if every file in it has the same
columns and types. This reads just the footer of a sample of files on the Hub:
one file per table / exchange / month (plus the first and last day), and
prints each distinct schema with where it occurs.

    ~/collector/venv/bin/python ~/ops/tools/schema_survey.py
    (uses the token in ~/collector/hf_token; reads only, uploads nothing)
"""

from __future__ import annotations

import re
import sys
from collections import defaultdict
from pathlib import Path

REPO = "Goooddy/crypto-lob-stream"
TOKEN = Path.home() / "collector" / "hf_token"


def main():
    import pyarrow.parquet as pq
    from huggingface_hub import HfApi, HfFileSystem
    tok = TOKEN.read_text().strip() if TOKEN.exists() else None
    files = [f for f in HfApi(token=tok).list_repo_files(REPO, repo_type="dataset") if f.endswith(".parquet")]
    print(f"{len(files):,} parquet files on the Hub")
    groups = defaultdict(list)          # (top, table, exchange) -> [(month, day, path)]
    other = []
    for f in files:
        parts = f.split("/")
        if parts[0] == "v2" and len(parts) >= 5:
            key = ("v2", parts[1], parts[2])
        elif parts[0] == "trades" and len(parts) >= 3:
            key = ("v1", "trades", parts[1])
        else:
            other.append(f)
            continue
        m = re.search(r"(\d{4}-\d{2})-(\d{2})\.parquet$", f)
        groups[key].append((m.group(1) if m else "?", m.group(2) if m else "?", f))
    sample = []
    for key, fs in groups.items():
        fs.sort()
        by_month = {}
        for ym, d, p in fs:
            by_month.setdefault(ym, p)            # first file of each month
        sample += [(key, p) for p in sorted(set(by_month.values()) | {fs[0][2], fs[-1][2]})]
    print(f"reading footers of {len(sample)} sample files ...", flush=True)
    fs_ = HfFileSystem(token=tok)
    schemas = defaultdict(list)
    for key, p in sample:
        try:
            with fs_.open(f"datasets/{REPO}/{p}", "rb") as fh:
                s = pq.read_schema(fh)
            sig = tuple((n, str(t)) for n, t in zip(s.names, s.types))
        except Exception as e:  # noqa: BLE001
            sig = (("ERROR", f"{type(e).__name__}: {e}"[:120]),)
        schemas[(key[0], key[1], sig)].append((key[2], p.rsplit("/", 1)[-1][:10]))
    by_table = defaultdict(list)
    for (top, table, sig), where in schemas.items():
        by_table[(top, table)].append((sig, where))
    for (top, table), entries in sorted(by_table.items()):
        print(f"\n=== {top}/{table}: {len(entries)} distinct schema(s)")
        for i, (sig, where) in enumerate(sorted(entries, key=lambda e: -len(e[1])), 1):
            exch = sorted({w[0] for w in where})
            days = sorted(w[1] for w in where)
            print(f"  [{i}] {len(where)} sample files; exchanges: {', '.join(exch)}; days {days[0]}..{days[-1]}")
            print("      " + ", ".join(f"{n}:{t}" for n, t in sig))
    if other:
        print(f"\n{len(other)} other parquet files, e.g. {other[:3]}")


if __name__ == "__main__":
    sys.exit(main())
