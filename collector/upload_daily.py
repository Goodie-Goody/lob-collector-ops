#!/usr/bin/env python3
"""Daily Hugging Face upload for lob-collector.

For every finished UTC day not yet uploaded (from START_DAY on):
  1. merge that day's small Parquet files into one zstd file per series,
     keeping only rows whose timestamp_ms falls inside the day (files
     flushed just after midnight carry the day's last minutes);
  2. write a coverage CSV for the day (seconds covered, silences);
  3. upload everything to the dataset under v2/ in a single commit;
  4. check every file arrived with the right size, then record the day.
Raw files are deleted only for days that are confirmed uploaded AND older
than KEEP_DAYS, so a failed upload never loses data.

  upload_daily.py --check-token        who the token is, and what it may do
  upload_daily.py --dry-run [--day D]  build the day's files, upload nothing
  upload_daily.py [--day D] [--force]  upload (D before START_DAY needs --force)
"""
import argparse
import csv
import json
import re
import shutil
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

APP = Path(__file__).resolve().parent
DATA = APP / "data"
STAGE = APP / "upload_stage"
STATE = APP / "upload_state.json"
ARCHIVE = APP / "archive"        # daily merged files for exchanges we keep but do not publish
TOKEN = APP / "hf_token"
REPO = "Goooddy/crypto-lob-stream"
PREFIX = "v2"
START_DAY = date(2026, 12, 12)   # earlier days come from the GCP backfill
KEEP_DAYS = 7
# Exchanges whose data is published (Binance, Bybit and their futures feeds).
# Kept private, in ~/collector/archive: OKX and OKX swap (the OKX API agreement,
# s.9.4, forbids publishing Market Data, including public-endpoint data, without
# written consent), and Coinbase and Kraken (terms not yet checked).
PUBLISH_EXCHANGES = {"binance", "bybit", "binance_futures", "bybit_linear"}
SPILL_MIN = 15                   # minutes into the next day to look for late rows
NAME = re.compile(r"^(\d{4}-\d{2}-\d{2})-(\d{2})(\d{2})(\d{2})(?:_dup\d+)?\.parquet$")


def log(*a):
    print(datetime.now(timezone.utc).strftime("%H:%M:%S"), *a, flush=True)


def load_state():
    try:
        return json.loads(STATE.read_text())
    except FileNotFoundError:
        return {"uploaded": {}}


def save_state(st):
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(st, indent=1, sort_keys=True))
    tmp.replace(STATE)


def files_by_series(day, publish=True):
    """{series_dir: [paths]} for files that can hold rows from `day`, for the
    published exchanges (publish=True) or the kept-private ones (False)."""
    nxt = day + timedelta(days=1)
    out = {}
    for p in DATA.rglob("*.parquet"):
        m = NAME.match(p.name)
        if not m:
            continue
        d = date.fromisoformat(m.group(1))
        mins = int(m.group(2)) * 60 + int(m.group(3))
        rel = p.parent.relative_to(DATA).parts
        if len(rel) < 2 or (rel[1] in PUBLISH_EXCHANGES) != publish:
            continue
        if d == day or (d == nxt and mins <= SPILL_MIN):
            out.setdefault(p.parent.relative_to(DATA).as_posix(), []).append(p)
    return out


def silences(seconds, lo, hi, min_len=3):
    runs, prev = [], lo - 1
    for s in sorted(seconds) + [hi]:
        if s - prev - 1 >= min_len:
            runs.append(s - prev - 1)
        prev = s
    return runs


def _stream_series(paths, dest, lo, hi):
    """Write one series-day file by file, so memory holds one small input file
    at a time however big the day is. Input files are in flush order, which is
    time order; each file's rows are sorted. Returns (rows, first ms, last ms,
    set of covered seconds)."""
    writer, n, tmin, tmax, secs = None, 0, None, None, set()
    try:
        for p in paths:
            try:
                t = pq.read_table(p)
            except Exception as e:
                log(f"  skip unreadable {p.relative_to(DATA)}: {e}")
                continue
            ts = t["timestamp_ms"]
            t = t.filter(pc.and_(pc.greater_equal(ts, lo * 1000), pc.less(ts, hi * 1000)))
            if t.num_rows == 0:
                continue
            t = t.sort_by("timestamp_ms")
            if writer is None:
                writer = pq.ParquetWriter(dest, t.schema, compression="zstd", compression_level=6)
            elif not t.schema.equals(writer.schema):
                try:
                    t = t.cast(writer.schema)
                except Exception:
                    # A column changed type between files: unify on the larger type.
                    t = t.select([f.name for f in writer.schema if f.name in t.column_names])
                    t = pa.concat_tables([writer.schema.empty_table(), t], promote_options="permissive") \
                        .cast(writer.schema, safe=False)
            writer.write_table(t)
            col = t["timestamp_ms"]
            lo_ms, hi_ms = pc.min(col).as_py(), pc.max(col).as_py()
            tmin = lo_ms if tmin is None else min(tmin, lo_ms)
            tmax = hi_ms if tmax is None else max(tmax, hi_ms)
            secs.update(pc.unique(pc.divide(col, 1000)).to_pylist())
            n += t.num_rows
    finally:
        if writer is not None:
            writer.close()
    return n, tmin, tmax, secs


def build_day(day, dest_root=None, publish=True):
    """Merge one day into dest_root (default STAGE/<PREFIX>). Returns (files, coverage rows)."""
    lo = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())
    hi = lo + 86400
    if dest_root is None:
        dest_root = STAGE / PREFIX
        if STAGE.exists():
            shutil.rmtree(STAGE)
    made, cov = [], []
    for series, paths in sorted(files_by_series(day, publish).items()):
        dest = dest_root / series / f"{day.isoformat()}.parquet"
        dest.parent.mkdir(parents=True, exist_ok=True)
        n, tmin, tmax, secs = _stream_series(sorted(paths), dest, lo, hi)
        if n == 0:
            dest.unlink(missing_ok=True)
            continue
        made.append(dest)
        table = series.split("/", 1)[0]
        fmt = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S")  # noqa: E731
        row = {"series": series, "table": table, "rows": n,
               "first_utc": fmt(tmin), "last_utc": fmt(tmax), "coverage_pct": "",
               "silences_3s": "", "silent_s": "", "longest_s": ""}
        if table == "depth":
            runs = silences(secs, lo, hi)
            row.update(coverage_pct=round(100 * len(secs) / 86400, 3),
                       silences_3s=len(runs), silent_s=sum(runs),
                       longest_s=max(runs, default=0))
        cov.append(row)
    if cov:
        cdir = dest_root / "coverage"
        cdir.mkdir(parents=True, exist_ok=True)
        cpath = cdir / f"{day.isoformat()}.csv"
        with open(cpath, "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(cov[0]))
            w.writeheader()
            w.writerows(cov)
        made.append(cpath)
    return made, cov


def token():
    try:
        tok = TOKEN.read_text().strip()
    except FileNotFoundError:
        sys.exit(f"No token at {TOKEN}")
    if not tok.startswith("hf_"):
        raise RuntimeError(f"{TOKEN} is empty or not a Hugging Face token (they start with hf_); save it again")
    return tok


def check_token():
    from huggingface_hub import HfApi
    api = HfApi(token=token())
    me = api.whoami()
    print("user:", me.get("name"))
    at = (me.get("auth") or {}).get("accessToken") or {}
    print("token:", at.get("displayName"), "| role:", at.get("role"))
    for s in ((at.get("fineGrained") or {}).get("scoped") or []):
        print("  scope:", s.get("entity", {}).get("name"), s.get("entity", {}).get("type"),
              "->", ", ".join(s.get("permissions", [])))
    info = api.dataset_info(REPO)
    print(f"dataset {REPO}: reachable, {len(info.siblings or [])} files, last change {info.last_modified}")


def upload_day(day, made):
    from huggingface_hub import HfApi
    api = HfApi(token=token())
    api.upload_folder(folder_path=str(STAGE), repo_id=REPO, repo_type="dataset",
                      commit_message=f"{PREFIX}: {day.isoformat()} ({len(made)} files)")
    # Verify every file is there with the right size.
    paths = [p.relative_to(STAGE).as_posix() for p in made]
    remote = {}
    for i in range(0, len(paths), 100):
        for info in api.get_paths_info(REPO, paths[i:i + 100], repo_type="dataset"):
            remote[info.path] = getattr(info, "size", None)
    bad = [p for p, local in zip(paths, made) if remote.get(p) != local.stat().st_size]
    if bad:
        raise RuntimeError(f"{len(bad)} files missing or wrong size on HF, e.g. {bad[:3]}")
    return sum(p.stat().st_size for p in made)


def archive_day(day, st):
    """Keep the unpublished exchanges (OKX): one zstd file per series per day
    under ~/collector/archive, plus a coverage CSV. Never uploaded."""
    made, cov = build_day(day, dest_root=ARCHIVE, publish=False)
    st.setdefault("archived", {})[day.isoformat()] = {
        "files": len(made), "bytes": sum(p.stat().st_size for p in made)}
    if made:
        report(f"{day}: kept privately (not published): {len(made)} files, "
               f"{sum(p.stat().st_size for p in made) / 1e6:.1f} MB in {ARCHIVE}")


def cleanup(st):
    """Delete raw files for days uploaded, older than KEEP_DAYS, whose
    previous day is also uploaded (its tail may live in these files).
    A day's raw files go only once its unpublished exchanges are archived too."""
    cutoff = datetime.now(timezone.utc).date() - timedelta(days=KEEP_DAYS)
    done = set(st["uploaded"]) & set(st.get("archived", {}))
    removed = 0
    for p in DATA.rglob("*.parquet"):
        m = NAME.match(p.name)
        if not m:
            continue
        d = date.fromisoformat(m.group(1))
        prev = d - timedelta(days=1)
        if d < cutoff and d.isoformat() in done and (prev.isoformat() in done or prev < START_DAY):
            p.unlink()
            removed += 1
    if removed:
        log(f"cleanup: removed {removed} raw files older than {cutoff}")


REPORT = []


def report(line):
    log(line)
    REPORT.append(line)


def daily_email(subject):
    """One email per run: what was uploaded, the coverage, and current health."""
    sys.path.insert(0, str(APP))
    from notify import send
    try:
        import check_health
        ok, summary, problems = check_health.run()
        health = summary + "".join("\n  - " + p for p in problems)
    except Exception as e:
        ok, health = False, f"health check failed to run: {e}"
    body = "\n".join(REPORT) + "\n\nHealth now: " + health + \
        f"\n\nDataset: https://huggingface.co/datasets/{REPO}/tree/main/{PREFIX}"
    send(subject + ("" if ok else " | HEALTH PROBLEM"), body)


def main():
    try:
        run_main()
    except Exception as e:
        report(f"FAILED: {e.__class__.__name__}: {e}")
        if not any(a in sys.argv for a in ("--dry-run", "--check-token")):
            daily_email("UPLOAD FAILED")
        raise


def run_main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--day", help="YYYY-MM-DD (default: every pending day up to yesterday)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="allow a day before START_DAY or re-upload")
    ap.add_argument("--check-token", action="store_true")
    args = ap.parse_args()

    if args.check_token:
        return check_token()

    st = load_state()
    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    if args.day:
        days = [date.fromisoformat(args.day)]
        if days[0] > yesterday:
            sys.exit("That day has not finished yet (UTC).")
        if days[0] < START_DAY and not (args.force or args.dry_run):
            sys.exit(f"{days[0]} is before {START_DAY}; use --force to upload it anyway.")
    else:
        days, d = [], START_DAY
        while d <= yesterday:
            if d.isoformat() not in st["uploaded"]:
                days.append(d)
            d += timedelta(days=1)

    for day in days:
        if day.isoformat() in st["uploaded"] and not args.force and not args.dry_run:
            log(f"{day}: already uploaded, skipping")
            continue
        t0 = time.time()
        if not args.dry_run and day.isoformat() not in st.get("archived", {}):
            archive_day(day, st)
            save_state(st)
        made, cov = build_day(day)
        if not made:
            report(f"{day}: no data on disk")
            continue
        size = sum(p.stat().st_size for p in made)
        depth = [r for r in cov if r["table"] == "depth"]
        worst = min(depth, key=lambda r: r["coverage_pct"]) if depth else None
        report(f"{day}: {len(made)} files, {size / 1e6:.1f} MB, {len(cov)} series"
            + (f", lowest depth coverage {worst['coverage_pct']}% ({worst['series']})" if worst else "")
            + f" [{time.time() - t0:.0f}s]")
        if args.dry_run:
            log(f"dry run: files left in {STAGE} for inspection; nothing uploaded")
            continue
        sent = upload_day(day, made)
        st["uploaded"][day.isoformat()] = {"files": len(made), "bytes": sent,
                                           "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        save_state(st)
        shutil.rmtree(STAGE, ignore_errors=True)
        report(f"{day}: uploaded and verified ({sent / 1e6:.1f} MB)")
        bad = sorted((r for r in depth if r["coverage_pct"] < 99.9), key=lambda r: r["coverage_pct"])
        for r in bad[:10]:
            report(f"   {r['series']}: {r['coverage_pct']}% covered, {r['silences_3s']} silences, "
                   f"longest {r['longest_s']}s")
        if depth and not bad:
            report("   every depth series at 99.9% coverage or better")

    if not args.dry_run:
        cleanup(st)
        if not days:
            report(f"nothing to upload (daily uploads start with {START_DAY})")
        uploaded_now = [d for d in days if d.isoformat() in st["uploaded"]]
        subject = (f"uploaded {', '.join(d.isoformat() for d in uploaded_now)}" if uploaded_now
                   else "daily report: nothing uploaded")
        daily_email(subject)


if __name__ == "__main__":
    main()
