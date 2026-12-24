#!/usr/bin/env python3
"""Nightly job: per-minute features for every series, published to Hugging Face.

For every finished UTC day not yet done (from START_DAY on), in order:
  1. wait until the raw upload of that day is confirmed and no longer running;
  2. for each series found in the collector's raw files, one at a time and each in
     its own process: export the day, rebuild the book from where the previous day
     ended, compute the features (crypto-lob-stream's own code), check them;
  3. upload one Parquet file per series plus a quality CSV in a single commit, check
     every file arrived intact, then record the day.
Reads the collector's files and never changes them. A series that fails is reported
and left out; the rest are still published, and it starts afresh the next day.

  features_daily.py                          every pending day
  features_daily.py --day 2026-12-16 --no-upload    build one day and print the table
"""
import argparse
import csv
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

COLLECTOR = Path(os.environ.get("COLLECTOR_DIR", Path.home() / "collector"))
HOME = Path(os.environ.get("FEATURES_DIR", Path.home() / "features"))
SRC = Path(os.environ.get("FEATURES_SRC", COLLECTOR / "data"))   # old_days.py points this at downloaded days
WORK = HOME / "work"                       # raw/, features/, book_state/, extra_state/
STAGE = HOME / "upload_stage"
STATE = HOME / "state.json"
TOKEN = COLLECTOR / "hf_token_features"
REPO = "Goooddy/crypto-lob-stream-features"
START_DAY = date(2026, 12, 16)
KEEP_DAYS = 5                              # local copies of features and book states
WAIT_HOURS = 8                             # how long to wait for the raw upload
SCHEMA = json.loads((Path(__file__).resolve().parent / "schema.json").read_text())
MINUTES = 1440
MIN_VALID, MAX_CROSSED, MAX_MID_GAP_BPS = 0.01, 0.01, 5.0   # worse than this: the book is wrong, do not publish
# the same columns every day, whichever exchanges were recorded
QUALITY_COLS = ["day", "series", "published", "status", "detail", "minutes", "trades_known", "book_valid",
                "book_crossed", "mid_trade_gap_bps", "outage_s", "spread_bps", "depth_2bps_quote", "depth_2bps_known",
                "slip_100k_known", "funding_known", "open_interest_quote", "liquidations_known", "contract_size",
                "not_trades_dropped", "repeated_trades_dropped", "from_previous_day", "seconds", "peak_mb"]
QUALITY_TEXT = {"series", "status", "detail"}
QUALITY_BOOL = {"published", "from_previous_day"}
QUALITY_INT = {"minutes", "not_trades_dropped", "repeated_trades_dropped", "peak_mb"}
REPORT = []


def log(*a):
    print(datetime.now(timezone.utc).strftime("%H:%M:%S"), *a, flush=True)


def report(line):
    log(line)
    REPORT.append(line)


def load_state():
    try:
        return json.loads(STATE.read_text())
    except FileNotFoundError:
        return {"done": {}}


def save_state(st):
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(st, indent=1, sort_keys=True))
    tmp.replace(STATE)


# ── one series, one day (runs in its own process) ─────────────────────────────

def paths(sid, day):
    return {k: WORK / k / sid / f"{day}.{ext}" for k, ext in
            (("features", "parquet"), ("book_state", "npz"), ("extra_state", "parquet"))}


def raw_dirs(sid):
    from crypto_lob_stream.export import VENUES, venue_symbol
    venue, symbol = sid.split(".", 1)
    root, sym = WORK / "raw" / VENUES[venue], venue_symbol(venue, symbol)
    return {k: root / k / sym for k in ("orderbook", "trades", "funding", "open_interest", "liquidations")}


def chained(sid, day):
    """Was the day before built, and are its last hours still here to carry on from?"""
    prev = day - timedelta(days=1)
    p = paths(sid, prev)
    return p["book_state"].exists() and p["extra_state"].exists() and (raw_dirs(sid)["trades"] / str(prev)).is_dir()


def build_one(sid, day):
    """Build one series-day. Returns the quality row."""
    from crypto_lob_stream.export import export_series
    from crypto_lob_stream.features import PAPER_FEATURES, _run_series
    from dataclasses import asdict
    prev = day - timedelta(days=1)
    now, before, dirs = paths(sid, day), paths(sid, prev), raw_dirs(sid)
    # Carry on from yesterday if it was built and its last hours are still here;
    # otherwise replay the whole previous day first to warm the book and windows up.
    carry_on = chained(sid, day)
    if not carry_on:
        shutil.rmtree(dirs["orderbook"], ignore_errors=True)
        shutil.rmtree(dirs["trades"], ignore_errors=True)
    stats = export_series(SRC, WORK, sid, day if carry_on else prev, day)
    cfg = {**asdict(PAPER_FEATURES), "windows_s": list(PAPER_FEATURES.windows_s)}
    for p in now.values():
        p.parent.mkdir(parents=True, exist_ok=True)
    r = _run_series([{"sid": sid, "ym": str(day), "prev_ym": str(prev), "first": str(day), "last": str(day),
                      "raw_root": str(WORK), "data_root": str(WORK), "out": str(now["features"]),
                      "extra": True, "with_book": True, "features": cfg, "save_photos": False,
                      "state_in": str(before["book_state"]) if carry_on else None,
                      "state_out": str(now["book_state"])}])[0]
    row = {"series": sid, "day": str(day), "status": r["status"], "detail": r.get("detail", "")[:300],
           "from_previous_day": carry_on, "seconds": r["seconds"], "peak_mb": r.get("pid_rss_mb")}
    if r["status"] == "ok":
        row.update(finish(sid, day, now["features"]))
    else:
        for p in now.values():
            p.unlink(missing_ok=True)
    row.update({k: stats[k] for k in ("contract_size", "not_trades_dropped", "repeated_trades_dropped") if k in stats})
    if r["status"] != "ok":
        return row               # keep yesterday's hours: a retry of this day must carry on from them
    # Say it is built before yesterday's hours are deleted below: killed after that, a restart
    # takes this record instead of building the series again without them.
    mark = built_mark(sid, day)
    tmp = mark.with_suffix(".tmp")
    tmp.write_text(json.dumps(row))
    tmp.replace(mark)
    # tomorrow needs today's trades, futures tables and last hour of book; drop the rest
    for d in (dirs["orderbook"], dirs["trades"]):
        for x in d.iterdir() if d.is_dir() else ():
            if x.name != str(day):
                shutil.rmtree(x)
    for x in (dirs["orderbook"] / str(day)).glob("*.parquet"):
        if x.name != "23.parquet":
            x.unlink()
    for k in ("funding", "open_interest", "liquidations"):
        for x in dirs[k].glob("*.parquet"):
            if x.stem != str(day):
                x.unlink()
    return row


def built_mark(sid, day):
    return paths(sid, day)["features"].with_name(f"{day}.row.json")


def finish(sid, day, path):
    """Same columns and 1,440 rows for every series and day; then judge the result."""
    import polars as pl
    kind = "perpetuals" if sid.split(".")[0] in SCHEMA["perpetual_exchanges"] else "spot"
    f = pl.read_parquet(path)
    want = {c: getattr(pl, t) if t != "Datetime" else pl.Datetime("us", "UTC") for c, t in SCHEMA[kind]}
    extra = [c for c in f.columns if c not in want]
    if extra:
        raise RuntimeError(f"columns not in schema.json: {extra}")
    t0 = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    grid = pl.DataFrame({"time": [t0 + timedelta(minutes=i + 1) for i in range(MINUTES)]}).with_columns(
        pl.col("time").cast(want["time"]))
    built = f.height
    f = grid.join(f.with_columns(pl.col("time").cast(want["time"])), on="time", how="left")
    venue, symbol = sid.split(".", 1)
    f = f.with_columns(pl.lit(sid).alias("asset"), pl.lit(venue).alias("venue"), pl.lit(symbol).alias("symbol"))
    f = f.select([(pl.col(c) if c in f.columns else pl.lit(None)).cast(t).alias(c) for c, t in want.items()])
    # NaN and "unknown" are the same thing to a reader: one empty value, not two
    f = f.with_columns(pl.col(pl.Float64).fill_nan(None))
    tmp = path.with_suffix(".tmp")
    f.write_parquet(tmp, compression="zstd")
    tmp.replace(path)

    def mean(c):
        v = f[c].cast(pl.Float64).fill_null(0).mean()
        return round(v, 5)
    med = lambda c: None if f[c].null_count() == f.height else float(f"{f[c].median():.6g}")  # noqa: E731
    crossed = f["qc_book_crossed_frac"].mean() or 0.0
    gap = f["qc_mid_trade_gap_bps"].median()
    out = {"minutes": built, "trades_known": mean("qc_trades_present"), "book_valid": mean("qc_book_valid_frac"),
           "book_crossed": round(crossed, 5), "mid_trade_gap_bps": med("qc_mid_trade_gap_bps"),
           "outage_s": f["qc_book_outage_s"].sum(), "depth_2bps_known": mean("qc_book_depth_2bps_coverage"),
           "spread_bps": med("book_spread_bps_mean"), "depth_2bps_quote": med("book_depth_2bps_mean"),
           "slip_100k_known": mean("qc_slip_100k_coverage")}
    if kind == "perpetuals":
        out.update(funding_known=round(1 - f["funding_rate"].null_count() / f.height, 5),
                   open_interest_quote=med("oi_quote"), liquidations_known=mean("qc_liq_known"))
    why = []
    if out["book_valid"] < MIN_VALID:
        why.append("no valid order book")
    if crossed > MAX_CROSSED:
        why.append(f"book crossed {crossed:.1%} of the time")
    # a trade normally sits half a spread from the mid, so a coin with a coarse price step
    # (DOT: one step is many bps) is judged against its own spread
    if gap is not None and gap > max(MAX_MID_GAP_BPS, out["spread_bps"] or 0):
        why.append(f"mid {gap:.1f} bps from trades")
    out["published"] = not why
    if why:
        out["detail"] = "withheld: " + "; ".join(why)
    return out


# ── the whole day ─────────────────────────────────────────────────────────────

def run_series(sid, day):
    """build_one in a fresh process: memory is returned after every series, and one
    killed for using too much does not take the others with it."""
    res = WORK / "result.json"
    res.unlink(missing_ok=True)
    built_mark(sid, day).unlink(missing_ok=True)   # an earlier build's record isn't this one's
    p = subprocess.run([sys.executable, __file__, "--one", sid, "--day", str(day)], capture_output=True, text=True,
                       env={**os.environ, "POLARS_MAX_THREADS": "1", "MAIC_TMPDIR": str(WORK)})
    if res.exists():
        return json.loads(res.read_text())
    if built_mark(sid, day).exists() and all(x.exists() for x in paths(sid, day).values()):
        # built and recorded, then stopped before it reported back: the day before's raw hours
        # may be gone already, so its files and record are kept and used, not built again
        return json.loads(built_mark(sid, day).read_text())
    for x in [*paths(sid, day).values(), built_mark(sid, day)]:
        x.unlink(missing_ok=True)
    why = "killed (out of memory?)" if p.returncode < 0 else (p.stderr.strip().splitlines() or ["no output"])[-1]
    return {"series": sid, "day": str(day), "status": "error", "detail": f"exit {p.returncode}: {why}"[:300], "published": False}


def build_day(day, only=None, series=None, prepare=None):
    """``series``: what to build (default: every series the collector has). ``prepare``
    is called before each one, e.g. to download its files."""
    from crypto_lob_stream.venues import find_series
    qdir = WORK / "quality"
    qdir.mkdir(parents=True, exist_ok=True)
    partial = qdir / f"{day}.partial.json"     # lets an interrupted day continue
    rows = json.loads(partial.read_text()) if partial.exists() and not only else {}
    for sid in only or series or find_series(SRC):
        built = all(p.exists() for p in paths(sid, day).values())
        if not only and built and built_mark(sid, day).exists():
            # the files' own record is the truth about them: a build that stopped before it was
            # written down here, or one done since (by hand, say), replaces what was saved
            r = json.loads(built_mark(sid, day).read_text())
            if rows.get(sid) != r:
                rows[sid] = r
                log(f"{sid:<26} {r['status']:<7} (from its own record)")
                tmp = partial.with_suffix(".tmp")
                tmp.write_text(json.dumps(rows))
                tmp.replace(partial)
            continue
        # files with no record of their own are a build that stopped half way (a build removes
        # the earlier record before it starts): a saved row no longer describes them, so build
        if prepare:
            prepare(sid, day)
        r = rows[sid] = run_series(sid, day)
        log(f"{sid:<26} {r['status']:<7} valid {r.get('book_valid')}  outage {r.get('outage_s')} s  "
            f"{r.get('seconds')} s  {r.get('peak_mb')} MB  {r.get('detail', '')}")
        if not only:                              # a build of chosen series is not the day's record
            tmp = partial.with_suffix(".tmp")     # in one step: a crash must not leave half a file
            tmp.write_text(json.dumps(rows))
            tmp.replace(partial)
    if only:
        return [rows[s] for s in only]
    rows = [rows[s] for s in sorted(rows)]
    with open(qdir / f"{day}.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, QUALITY_COLS)
        w.writeheader()
        # this file is published: our own error messages stay in the log and the notification
        w.writerows({**r, "detail": "build failed"} if r["status"] == "error" else r for r in rows)
    return rows


def quality_parquet(src, dest):
    """The quality CSV as Parquet, with the same column types every day: Hugging Face's
    viewer only previews a dataset whose subsets are all one file type."""
    import polars as pl
    f = pl.read_csv(src, infer_schema=False)

    def typed(c):
        x = pl.col(c) if c in f.columns else pl.lit(None, pl.String)
        if c == "day":
            x = x.str.to_date("%Y-%m-%d")
        elif c in QUALITY_BOOL:
            x = x == "True"
        elif c not in QUALITY_TEXT:
            x = x.cast(pl.Float64)
            x = x.cast(pl.Int64) if c in QUALITY_INT else x
        return x.alias(c)
    f.select([typed(c) for c in QUALITY_COLS]).write_parquet(dest, compression="zstd")


def missing_quality_parquets(api, made):
    """Earlier days whose quality report is on the Hub as CSV only: make the Parquet copy
    too, to go up with today's files. Never a reason to fail the day."""
    try:
        from huggingface_hub import hf_hub_download
        names = {Path(e.path).name for e in api.list_repo_tree(REPO, path_in_repo="quality", repo_type="dataset")}
        out = []
        for n in sorted(names):
            dest = STAGE / "quality" / f"{n[:-4]}.parquet"
            if n.endswith(".csv") and dest.name not in names and dest not in made:
                quality_parquet(hf_hub_download(REPO, f"quality/{n}", repo_type="dataset", token=False,
                                                local_dir=STAGE / "earlier"), dest)
                out.append(dest)
        return out
    except Exception as e:  # noqa: BLE001
        log(f"(quality reports of earlier days not converted: {type(e).__name__})")
        return []


def stage(day, rows):
    shutil.rmtree(STAGE, ignore_errors=True)
    made = []
    for r in rows:
        if r.get("published"):
            venue, symbol = r["series"].split(".", 1)
            kind = "perpetuals" if venue in SCHEMA["perpetual_exchanges"] else "spot"
            dest = STAGE / kind / venue / symbol / f"{day}.parquet"
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(paths(r["series"], day)["features"], dest)
            made.append(dest)
    q = STAGE / "quality" / f"{day}.csv"
    q.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(WORK / "quality" / f"{day}.csv", q)
    quality_parquet(q, q.with_suffix(".parquet"))
    return made + [q, q.with_suffix(".parquet")]


def collector_module(name):
    if str(COLLECTOR) not in sys.path:
        sys.path.insert(0, str(COLLECTOR))
    return __import__(name)


def upload(day, made):
    from huggingface_hub import HfApi
    api = HfApi(token=TOKEN.read_text().strip())
    n = sum(p.parent.name != "quality" for p in made)
    made = made + missing_quality_parquets(api, made)
    rel = [p.relative_to(STAGE).as_posix() for p in made]
    api.upload_folder(folder_path=str(STAGE), repo_id=REPO, repo_type="dataset", allow_patterns=rel,
                      commit_message=f"{day}: features for {n} series")
    up = collector_module("upload_daily")
    up.REPO = REPO                             # reuse the raw uploader's size and hash check
    bad = up.verify_remote(api, rel, made)
    if bad:
        raise RuntimeError(f"{len(bad)} files did not arrive intact, e.g. {bad[:3]}")
    return sum(p.stat().st_size for p in made)


def raw_uploaded(day):
    try:
        return str(day) in json.loads((COLLECTOR / "upload_state.json").read_text())["uploaded"]
    except (FileNotFoundError, KeyError, ValueError):
        return False


def upload_running(service="lob-upload.service"):
    try:
        s = subprocess.run(["systemctl", "show", "-p", "ActiveState", "--value", service],
                           capture_output=True, text=True).stdout.strip()
    except FileNotFoundError:
        return False
    return s in ("activating", "active", "deactivating")


def wait_for_upload(day):
    end = time.time() + WAIT_HOURS * 3600
    while not raw_uploaded(day) or upload_running():
        if time.time() > end:
            return False
        time.sleep(60)
    return True


def cleanup(day):
    cut = str(day - timedelta(days=KEEP_DAYS))
    for k in ("features", "book_state", "extra_state"):
        for p in (WORK / k).rglob("20*.*"):
            if p.name.split(".")[0] < cut:
                p.unlink()
    for p in (WORK / "quality").glob("*.partial.json"):
        if p.name[:10] <= str(day):
            p.unlink()
    for p in (WORK / "features").glob("*/*.row.json"):          # a finished day's own records go with it
        if p.name[:10] <= str(day):
            p.unlink()


def run_pending():
    st, yesterday = load_state(), datetime.now(timezone.utc).date() - timedelta(days=1)
    day, done = START_DAY, []
    while day <= yesterday:
        if str(day) not in st["done"]:
            if not wait_for_upload(day):
                report(f"{day}: raw upload not confirmed after {WAIT_HOURS} h; will try again tomorrow night")
                break
            t0 = time.time()
            rows = build_day(day)
            good = [r for r in rows if r.get("published")]
            if not good:
                raise RuntimeError(f"{day}: no series could be built, e.g. {rows[:1]}")
            size = upload(day, stage(day, rows))
            st["done"][str(day)] = {"series": len(good), "bytes": size,
                                    "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
            save_state(st)
            shutil.rmtree(STAGE, ignore_errors=True)
            cleanup(day)
            done.append(str(day))
            peak = max((r.get("peak_mb") or 0) for r in rows)
            report(f"{day}: {len(good)} of {len(rows)} series published and verified, {size / 1e6:.1f} MB, "
                   f"{(time.time() - t0) / 60:.0f} min, peak {peak} MB")
            for r in rows:
                if not r.get("published"):
                    report(f"   NOT PUBLISHED {r['series']}: {r.get('detail')}")
                elif r["book_valid"] < 0.95:
                    report(f"   {r['series']}: book valid {r['book_valid']:.1%} of the day")
        day += timedelta(days=1)
    return done


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--day", type=date.fromisoformat)
    ap.add_argument("--series", nargs="+", help="with --day --no-upload: only these")
    ap.add_argument("--no-upload", action="store_true", help="build --day and stop")
    ap.add_argument("--one", help=argparse.SUPPRESS)
    a = ap.parse_args()
    WORK.mkdir(parents=True, exist_ok=True)
    if a.one:
        row = build_one(a.one, a.day)
        (WORK / "result.json").write_text(json.dumps(row))
        return
    if a.no_upload:
        if not a.day or a.day >= datetime.now(timezone.utc).date():
            sys.exit("--no-upload needs --day, a finished UTC day")
        rows = build_day(a.day, a.series)
        bad = [r for r in rows if not r.get("published")]
        print(f"\n{len(rows) - len(bad)} of {len(rows)} series could be published. Nothing was uploaded.")
        for r in bad:
            print(f"  {r['series']}: {r.get('detail')}")
        sys.exit(bool(bad))
    if a.day or a.series:
        sys.exit("--day and --series go with --no-upload; without it every pending day is run in order")
    send = collector_module("notify").send
    try:
        done = run_pending()
    except Exception as e:
        report(f"FAILED: {type(e).__name__}: {e}")
        send("PROBLEM: features job failed", "\n".join(REPORT))
        raise
    problem = any("NOT PUBLISHED" in x or "not confirmed" in x for x in REPORT)
    if REPORT:
        send(("PROBLEM: " if problem else "") + f"features {', '.join(done) or 'not updated'}",
             "\n".join(REPORT) + f"\n\nhttps://huggingface.co/datasets/{REPO}")
    else:
        log("nothing to do")


if __name__ == "__main__":
    main()
