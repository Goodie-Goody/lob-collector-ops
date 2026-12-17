#!/usr/bin/env python3
"""Correct next_funding_ms in the published OKX perpetuals funding files.

Until crypto-lob-stream 0.12.4 the recorder saved the settlement AFTER the coming one, so the
column is 8 hours too late (BTC, ETH and SOL settle every 8 hours). This moves it back, in the
old rows only, and updates each day's checksum list. No other column or file changes, and the
originals stay in the dataset's history. Rows that are right already are left alone, so it is
safe to run again.

  ~/collector/venv/bin/python ~/ops/tools/fix_okx_funding.py              # shows what would change
  ~/collector/venv/bin/python ~/ops/tools/fix_okx_funding.py --publish    # uploads, then checks
"""
import argparse
import csv
import io
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

REPO = "Goooddy/crypto-lob-stream"
FOLDER = "v2/funding/okx_swap"
H8 = 8 * 3_600_000
LATE = 10 * 60_000        # a push just after a settlement can still carry that settlement


def corrected(table):
    """(table, rows changed). Raises ValueError if the result would not make sense."""
    ts, nxt = table["timestamp_ms"].to_pylist(), table["next_funding_ms"].to_pylist()
    # A time more than 8 hours ahead can't be the coming settlement. The recorder was upgraded
    # once, so every row up to the last such row was written by the old one.
    old = max((i + 1 for i, (t, n) in enumerate(zip(ts, nxt)) if n is not None and n - t > H8), default=0)
    new = [n - H8 if i < old and n is not None else n for i, n in enumerate(nxt)]
    for t, n in zip(ts, new):
        if n is not None and (n % H8 or not -LATE <= n - t <= H8):
            raise ValueError(f"row at {t}: the settlement would be {n}")
    col = table.schema.get_field_index("next_funding_ms")
    return table.set_column(col, table.schema.field(col), pa.array(new, pa.int64())), old


def new_manifest(text, files):
    """A day's checksum list with new {path: (bytes, rows, sha256)}: (csv text, sha256 text)."""
    rows = list(csv.reader(io.StringIO(text)))
    missing = set(files) - {r[0] for r in rows}
    if missing:
        raise ValueError(f"not in the checksum list: {sorted(missing)}")
    rows = rows[:1] + [[r[0], *map(str, files[r[0]])] if r[0] in files else r for r in rows[1:]]
    out = io.StringIO(newline="")
    csv.writer(out).writerows(rows)
    return out.getvalue(), "".join(f"{r[3]}  {r[0]}\n" for r in rows[1:])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--publish", action="store_true")
    a = ap.parse_args()
    sys.path.insert(0, str(Path.home() / "collector"))
    import upload_daily as up
    from huggingface_hub import HfApi, hf_hub_download

    api = HfApi(token=up.token())
    at = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%d %b %H:%M")  # noqa: E731
    with tempfile.TemporaryDirectory() as d:
        got, out = Path(d) / "got", Path(d) / "out"

        def get(path):
            return Path(hf_hub_download(REPO, path, repo_type="dataset", local_dir=got, token=False))

        days = {}
        files = sorted(f.path for f in api.list_repo_tree(REPO, FOLDER, recursive=True, repo_type="dataset")
                       if f.path.endswith(".parquet"))
        for path in files:
            before = pq.read_table(get(path))
            after, n = corrected(before)
            if not n:
                continue
            dest = out / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(after, dest, compression="zstd")
            back = pq.read_table(dest)
            keep = [c for c in before.column_names if c != "next_funding_ms"]
            if back.schema != before.schema or back.select(keep) != before.select(keep):
                sys.exit(f"{path}: something other than next_funding_ms changed; nothing was uploaded")
            days.setdefault(dest.stem, {})[path] = (dest.stat().st_size, back.num_rows, up._sha256(dest))
            t, o, c = (before["timestamp_ms"][0].as_py(), before["next_funding_ms"][0].as_py(),
                       after["next_funding_ms"][0].as_py())
            print(f"{path}: {n} of {back.num_rows} rows; e.g. at {at(t)}: {at(o)} -> {at(c)}")
        for day, changed in days.items():
            c, s = new_manifest(get(f"v2/manifests/{day}.csv").read_bytes().decode(), changed)
            for ext, text in (("csv", c), ("sha256", s)):
                p = out / f"v2/manifests/{day}.{ext}"
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(text.encode())
        made = sorted(p for p in out.rglob("*") if p.is_file())
        print(f"\n{len(files)} files read, {sum(map(len, days.values()))} to correct, on {len(days)} days")
        if not made or not a.publish:
            print("Nothing uploaded." + (" Add --publish to upload." if made else " Everything is right already."))
            return
        paths = [p.relative_to(out).as_posix() for p in made]
        api.upload_folder(folder_path=str(out), repo_id=REPO, repo_type="dataset", allow_patterns=paths,
                          commit_message="Correct next_funding_ms on okx_swap (it was one settlement too late)")
        bad = up.verify_remote(api, paths, made)
        if bad:
            sys.exit(f"{len(bad)} files did not arrive intact, e.g. {bad[:3]}. Run this again.")
        print(f"Uploaded and checked: {len(made)} files.")


if __name__ == "__main__":
    main()
