"""Experiment (added after the results, 2 Jan 2027): is Bybit's push rate why R1 differs on ETH and SOL?

CryptoHFTData records Bybit's 50-level book, pushed every 20 ms; we record the 200-level book, pushed every
100 ms (checks.py cadence, 2 Jan 2027). So when each second's book is taken, ours can be up to 100 ms
behind theirs. This makes a copy of their converted Bybit files with the book as a 100 ms stream would
have delivered it, and the comparison is then run on the copy:

* their updates are put in 100 ms windows by Bybit's time (exchange_ts); each window becomes one batch
  holding each level's last size in it, stamped at the window's end, so it arrives up to 100 ms late, as
  ours does. Its receive time moves by the same amount, so rows are read in the same order as before.
  It keeps the first row's previous id and the last row's id, so the first batch after a snapshot
  still links to it (reconstruct's CHAINED rule);
* a window in which a snapshot arrives is not delayed past it (counted as windows_at_a_snapshot), so
  no update is applied after a snapshot received later: it keeps its own time, and is received just
  before the snapshot;
* receive times never go back, in a file or from one file to the next: export applies Bybit's book
  rows in receive-time order, so a batch received before the one ahead of it (the network delay can
  drop by more than 100 ms between two) would be applied first, and read as a gap (found 2 Jan 2027:
  95 gaps on SOL and 29 on ETH in the first run, where their book had none);
* snapshots, trades, funding, open interest and liquidations are copied unchanged.

If the push rate is why R1 differs, R1 between ours and the thinned copy agrees much more closely than
between ours and theirs (31 Dec: Spearman 0.92 on ETH, 0.95 on SOL); if it doesn't move, it isn't.

    python thin.py --theirs ~/second-recording/theirs-raw --out ~/second-recording/theirs-raw-bybit100 \\
        --series bybit_linear.ETHUSDT bybit_linear.SOLUSDT

Their files are only read. Counts only are printed.
"""
import argparse
import json
import os
import shutil
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")
import polars as pl
from clock_experiment import folder

STEP_MS = 100


def thin(depth: pl.DataFrame, snapshot_times: pl.Series, step: int = STEP_MS,
         floor: int | None = None) -> tuple[pl.DataFrame, dict]:
    """One file's depth rows as a `step`-ms stream: one batch a window, each level's last size, stamped
    at the window's end, or at its last update where a snapshot arrives before the window's end.
    Receive times never go below `floor` (the last one of the file before) or back from one batch to
    the next; the last is returned as n["floor"]."""
    if depth.is_empty():
        return depth, {"rows_in": 0, "rows_out": 0, "windows": 0, "windows_at_a_snapshot": 0, "floor": floor}
    cols = depth.columns
    d = depth.with_row_index("_row").with_columns((pl.col("exchange_ts") // step).alias("_w"))
    win = d.group_by("_w").agg(
        pl.col("exchange_ts").max().alias("_last_ex"), pl.col("timestamp_ms").max().alias("_last_rx"),
        pl.col("first_update_id").sort_by("_row").first().alias("_first_id"),
        pl.col("last_update_id").sort_by("_row").last().alias("_last_id"))
    win = win.with_columns(((pl.col("_w") + 1) * step).alias("_stamp"))
    win = win.with_columns((pl.col("_last_rx") + pl.col("_stamp") - pl.col("_last_ex")).alias("_rx"))
    rising = lambda e: (pl.max_horizontal(e, pl.lit(floor)) if floor is not None else e).cum_max()  # noqa: E731
    win = win.sort("_w").with_columns(rising(pl.col("_rx")).alias("_rx"))
    snaps = pl.DataFrame({"_snap": snapshot_times.cast(pl.Int64).sort()})
    at_snapshot = 0
    if snaps.height:
        nxt = win.sort("_last_rx").join_asof(snaps.set_sorted("_snap"), left_on="_last_rx", right_on="_snap",
                                             strategy="forward", allow_exact_matches=False).sort("_w")
        blocked = nxt["_snap"].is_not_null() & (nxt["_snap"] <= nxt["_rx"])
        # received just before the snapshot: after the batch before it, which arrived before the snapshot
        nxt = nxt.with_columns(
            pl.when(blocked).then(pl.col("_last_ex")).otherwise(pl.col("_stamp")).alias("_stamp"),
            pl.when(blocked).then(pl.col("_snap") - 1).otherwise(pl.col("_rx")).alias("_rx"))
        at_snapshot = int(blocked.sum())
        win = nxt.drop("_snap").with_columns(rising(pl.col("_rx")).alias("_rx"))
    last = (d.group_by(["_w", "side", "price"]).agg(pl.all().sort_by("_row").last())
            .join(win, on="_w"))
    out = (last.with_columns(pl.col("_stamp").alias("exchange_ts"), pl.col("_rx").alias("timestamp_ms"),
                             pl.col("_first_id").alias("first_update_id"), pl.col("_last_id").alias("last_update_id"))
           .sort(["_w", "_row"]).select(cols))
    return out, {"rows_in": depth.height, "rows_out": out.height, "windows": win.height,
                 "windows_at_a_snapshot": at_snapshot, "floor": int(win["_rx"].max())}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--theirs", required=True, type=Path, help="CryptoHFTData converted (to_raw.py's folder)")
    ap.add_argument("--out", required=True, type=Path, help="a new folder for the thinned copy")
    ap.add_argument("--series", nargs="+", required=True)
    ap.add_argument("--step-ms", type=int, default=STEP_MS)
    args = ap.parse_args()
    src, dst = args.theirs.expanduser(), args.out.expanduser()
    if dst.resolve() == src.resolve():
        raise SystemExit("--out must be a new folder: their converted files are only read")
    for s in args.series:
        if not s.startswith("bybit_linear."):
            raise SystemExit(f"{s}: this experiment is for Bybit perpetuals")
        sub = folder(s)
        snap_files = sorted((src / "snapshots" / sub).glob("*.parquet"))
        snap_times = (pl.concat([pl.read_parquet(f, columns=["timestamp_ms"]) for f in snap_files])["timestamp_ms"]
                      .unique() if snap_files else pl.Series([], dtype=pl.Int64))
        total = {"rows_in": 0, "rows_out": 0, "windows": 0, "windows_at_a_snapshot": 0}
        floor = None                             # receive times carry on from one depth file to the next
        for table_dir in sorted(p for p in src.iterdir() if (p / sub).is_dir()):
            for f in sorted((table_dir / sub).glob("*.parquet")):
                out = dst / f.relative_to(src)
                out.parent.mkdir(parents=True, exist_ok=True)
                if table_dir.name != "depth":
                    shutil.copyfile(f, out)
                    continue
                thinned, n = thin(pl.read_parquet(f), snap_times, args.step_ms, floor)
                floor = n["floor"]
                thinned.write_parquet(out)
                for k in total:
                    total[k] += n[k]
        print(json.dumps({"series": s, "step_ms": args.step_ms, **total}), flush=True)


if __name__ == "__main__":
    main()
