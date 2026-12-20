#!/usr/bin/env python3
"""Daily Hugging Face upload for lob-collector.

For every finished UTC day not yet uploaded (from START_DAY on):
  1. merge that day's small Parquet files into one zstd file per series,
     keeping only rows whose timestamp_ms falls inside the day (files
     flushed just after midnight carry the day's last minutes);
  2. write a coverage CSV for the day (seconds covered, silences);
  3. upload everything to the dataset under v2/ in a single commit;
  4. check every file arrived with the right size and SHA-256 (as Hugging
     Face reports it), then record the day.
Raw files are deleted only for days that are confirmed uploaded AND older
than KEEP_DAYS, so a failed upload never loses data.

  upload_daily.py --check-token        who the token is, and what it may do
  upload_daily.py --dry-run [--day D]  build the day's files, upload nothing
  upload_daily.py [--day D] [--force]  upload (D before START_DAY needs --force)
"""
import argparse
import csv
import hashlib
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
KEEP_DAYS = 5
# Exchanges whose data is published. Since 14 Dec 2026: every exchange we capture
# (the owner's decision, with a public commitment on the dataset card to take any
# exchange's data down on request). Set a set of names here to publish only those;
# the rest are then kept privately in ~/collector/archive.
PUBLISH_EXCHANGES = None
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
        published = PUBLISH_EXCHANGES is None or rel[1] in PUBLISH_EXCHANGES if len(rel) >= 2 else False
        if len(rel) < 2 or published != publish:
            continue
        if d == day or (d == nxt and mins <= SPILL_MIN):
            out.setdefault(p.parent.relative_to(DATA).as_posix(), []).append(p)
    return out


def silences(seconds, lo, hi, min_len=3):
    """Lengths of runs of >= min_len seconds with no update."""
    return [n for _, n in silence_runs(seconds, lo, hi, min_len)]


def silence_runs(seconds, lo, hi, min_len=3):
    """(first silent second, length) for every run of >= min_len seconds in
    [lo, hi) with no update."""
    runs, prev = [], lo - 1
    for s in sorted(seconds) + [hi]:
        if s - prev - 1 >= min_len:
            runs.append((prev + 1, s - prev - 1))
        prev = s
    return runs


OUTAGE_MIN_S = 300      # a silence this long is an outage even without a reconnect marker
MARKER_AFTER_S = 60     # a reconnect/snapshot/sequence gap this soon after a silence ends marks it as an outage


SHORT_BEFORE_S = 6      # a fresh snapshot arrives this soon after the silence it ends


def short_outages(ex_secs, snaps, lo, hi):
    """Silences of 1-2 s caused by a reconnect. Since 0.12.2 the recorder reconnects at
    once, so a real outage can be this short. On its own, a second without an update is
    normal on a slow coin, so one counts only if this coin's own fresh snapshot follows
    it directly, and at most one (the longest, then the nearest) per snapshot."""
    runs = [(a, n) for a, n in silence_runs(ex_secs, lo, hi, 1)]
    taken = {}
    for m in sorted(snaps):
        near = [(n, a) for a, n in runs if m - SHORT_BEFORE_S <= a + n - 1 <= m]
        if near and max(near)[0] < 3:          # 3 s and more: counted by classify()
            n, a = max(near)
            taken[a] = n
    return list(taken.values())


def classify(ex_secs, markers, lo, hi):
    """Split a depth series' silences (on the exchange's clock) into outages
    (the stream broke: it resumed with a reconnect, a fresh snapshot or a
    sequence gap, or it lasted >= OUTAGE_MIN_S) and quiet stretches (the book
    simply did not change, so the exchange sent nothing)."""
    marks = sorted(markers)
    import bisect
    out, quiet = [], []
    for start, n in silence_runs(ex_secs, lo, hi):
        end = start + n
        i = bisect.bisect_left(marks, end - 5)
        resumed_with_marker = i < len(marks) and marks[i] <= end + MARKER_AFTER_S
        (out if (n >= OUTAGE_MIN_S or resumed_with_marker) else quiet).append(n)
    return out, quiet


def snapshot_seconds(series, day, lo, hi):
    """Seconds at which this depth series got a fresh full book."""
    _, ex, asset = series.split("/", 2)
    secs = set()
    for p in files_by_series_raw("snapshots", ex, asset, day):
        try:
            ts = pq.read_table(p, columns=["timestamp_ms"])["timestamp_ms"]
        except Exception:
            continue
        secs.update(int(v) // 1000 for v in pc.unique(ts).to_pylist() if lo * 1000 <= v < hi * 1000)
    return secs


def markers_for(series, day, lo, hi):
    """Seconds at which this depth series' stream broke or restarted: fresh
    snapshots, sequence gaps, and (exchange-wide) connects/disconnects."""
    _, ex, asset = series.split("/", 2)
    secs = set()
    for table, sub in (("snapshots", asset), ("gaps", asset)):
        paths = files_by_series_raw(table, ex, sub, day)
        for p in paths:
            try:
                ts = pq.read_table(p, columns=["timestamp_ms"])["timestamp_ms"]
            except Exception:
                continue
            secs.update(int(v) // 1000 for v in ts.to_pylist() if lo * 1000 <= v < hi * 1000)
    for p in files_by_series_raw("connections", ex, "ALL", day):
        try:
            t = pq.read_table(p, columns=["timestamp_ms", "event"])
        except Exception:
            continue
        for v, e in zip(t["timestamp_ms"].to_pylist(), t["event"].to_pylist()):
            if e == "connect" and lo * 1000 <= v < hi * 1000:
                secs.add(int(v) // 1000)
    return secs


def files_by_series_raw(table, ex, asset, day):
    d = DATA / table / ex / asset
    if not d.is_dir():
        return []
    nxt = day + timedelta(days=1)
    out = []
    for p in d.glob("*.parquet"):
        m = NAME.match(p.name)
        if not m:
            continue
        fd = date.fromisoformat(m.group(1))
        mins = int(m.group(2)) * 60 + int(m.group(3))
        if fd == day or (fd == nxt and mins <= SPILL_MIN) or (fd == day - timedelta(days=1) and mins >= 1430):
            out.append(p)
    return out


def _stream_series(paths, dest, lo, hi):
    """Write one series-day file by file, so memory holds one small input file
    at a time however big the day is. Input files are in flush order, which is
    time order; each file's rows are sorted. Returns (rows, first ms, last ms,
    seconds with an update by our clock, seconds by the exchange's clock,
    delivery delays in ms (sampled))."""
    writer, n, tmin, tmax, secs, ex_secs, delays = None, 0, None, None, set(), set(), []
    # One schema for the whole day: the union of every file's columns, so a column added
    # by a newer package version (e.g. trades.fill_count in 0.11.0) is kept, and older
    # files get it as null. Footers only; cheap.
    schemas = []
    for p in paths:
        try:
            schemas.append(pq.read_schema(p))
        except Exception:  # noqa: BLE001 - unreadable files are skipped below
            pass
    union = pa.unify_schemas(schemas, promote_options="permissive") if schemas else None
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
            if union is not None and not t.schema.equals(union):
                for f in union:
                    if f.name not in t.column_names:
                        t = t.append_column(f, pa.nulls(t.num_rows, type=f.type))
                t = t.select(union.names)
                try:
                    t = t.cast(union)
                except Exception:  # noqa: BLE001 - fall through to the per-file handling below
                    pass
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
            if "exchange_ts" in t.column_names:
                ex = t["exchange_ts"]
                ok = pc.and_(pc.is_valid(ex), pc.greater(ex, 0))
                ex_ok = ex.filter(ok)
                if len(ex_ok):
                    ex_secs.update(pc.unique(pc.divide(ex_ok, 1000)).to_pylist())
                    d = pc.subtract(col.filter(ok), ex_ok)
                    delays += pc.min_max(d).as_py().values()   # the exact extremes are always kept
                    if len(d) > 2000:
                        d = d.take(pa.array(range(0, len(d), len(d) // 2000)))
                    delays.extend(d.to_pylist())
            n += t.num_rows
    finally:
        if writer is not None:
            writer.close()
    return n, tmin, tmax, secs, ex_secs, delays


def build_day(day, dest_root=None, publish=True):
    """Merge one day into dest_root (default STAGE/<PREFIX>). Returns (files, coverage rows)."""
    lo = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())
    hi = lo + 86400
    if dest_root is None:
        dest_root = STAGE / PREFIX
        if STAGE.exists():
            shutil.rmtree(STAGE)
    made, cov, nrows = [], [], {}
    for series, paths in sorted(files_by_series(day, publish).items()):
        dest = dest_root / series / f"{day.isoformat()}.parquet"
        dest.parent.mkdir(parents=True, exist_ok=True)
        n, tmin, tmax, secs, ex_secs, delays = _stream_series(sorted(paths), dest, lo, hi)
        if n == 0:
            dest.unlink(missing_ok=True)
            continue
        made.append(dest)
        nrows[dest] = n
        table = series.split("/", 1)[0]
        fmt = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S")  # noqa: E731
        row = {"series": series, "table": table, "rows": n,
               "first_utc": fmt(tmin), "last_utc": fmt(tmax),
               "available_pct": "", "outages": "", "outage_s": "", "longest_outage_s": "",
               "quiet_stretches": "", "quiet_s": "", "longest_quiet_s": "",
               "update_seconds_pct": "", "clock": "", "delay_p99_s": "", "delay_max_s": "",
               "delay_min_s": ""}
        if table == "depth":
            use_ex = len(ex_secs) > 0
            heard = ex_secs if use_ex else secs
            out, quiet = classify(heard, markers_for(series, day, lo, hi), lo, hi)
            out += short_outages(heard, snapshot_seconds(series, day, lo, hi), lo, hi)
            row.update(available_pct=round(100 * (1 - sum(out) / 86400), 3),
                       outages=len(out), outage_s=sum(out), longest_outage_s=max(out, default=0),
                       quiet_stretches=len(quiet), quiet_s=sum(quiet), longest_quiet_s=max(quiet, default=0),
                       update_seconds_pct=round(100 * len(ex_secs if use_ex else secs) / 86400, 3),
                       clock="exchange" if use_ex else "receive")
            if delays:
                dl = sorted(delays)
                row.update(delay_p99_s=round(dl[int(0.99 * (len(dl) - 1))] / 1000, 3),
                           delay_max_s=round(dl[-1] / 1000, 3), delay_min_s=round(dl[0] / 1000, 3))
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
    if nrows:
        made.extend(write_manifest(day, dest_root, nrows))
    return made, cov


def _sha256(path, chunk=1 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(chunk), b""):
            h.update(b)
    return h.hexdigest()


def _hashes(path, chunk=1 << 20):
    """(sha256, git blob sha1) in one read. Hugging Face reports the SHA-256 for large
    (LFS/Xet) files and the git blob id for small ones, so we need both to compare."""
    h, g = hashlib.sha256(), hashlib.sha1()
    g.update(f"blob {path.stat().st_size}\0".encode())
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(chunk), b""):
            h.update(b)
            g.update(b)
    return h.hexdigest(), g.hexdigest()


def write_manifest(day, dest_root, nrows):
    """v2/manifests/<day>.csv: every data file of the day with its size, row count and
    SHA-256, so a download can be checked in one step (the coverage CSV is listed by
    its own path in the coverage folder and is not included). The same hashes go in
    v2/manifests/<day>.sha256 in the format `sha256sum -c` reads, with paths from the
    dataset's root. Returns both paths."""
    mdir = dest_root / "manifests"
    mdir.mkdir(parents=True, exist_ok=True)
    mpath = mdir / f"{day.isoformat()}.csv"
    spath = mdir / f"{day.isoformat()}.sha256"
    rows = []
    for f in sorted(nrows):
        rows.append((f"{PREFIX}/" + f.relative_to(dest_root).as_posix(), f.stat().st_size, nrows[f], _sha256(f)))
    with open(mpath, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["path", "bytes", "rows", "sha256"])
        w.writerows(rows)
    spath.write_text("".join(f"{sha}  {path}\n" for path, _, _, sha in rows), encoding="utf-8")
    return [mpath, spath]


def verify_remote(api, paths, made):
    """Every uploaded file must be on the Hub with our size AND our content hash:
    the SHA-256 Hugging Face keeps for large files, or the git blob id for small ones.
    Returns a list of problems (empty if all is well)."""
    remote = {}
    for i in range(0, len(paths), 100):
        for info in api.get_paths_info(REPO, paths[i:i + 100], repo_type="dataset"):
            remote[info.path] = info
    bad = []
    for p, local in zip(paths, made):
        info = remote.get(p)
        if info is None:
            bad.append(f"{p}: missing")
            continue
        if getattr(info, "size", None) != local.stat().st_size:
            bad.append(f"{p}: size {getattr(info, 'size', None)} != {local.stat().st_size}")
            continue
        sha, git = _hashes(local)
        lfs = getattr(info, "lfs", None)
        if lfs is not None and getattr(lfs, "sha256", None):
            if lfs.sha256 != sha:
                bad.append(f"{p}: sha256 differs")
        elif getattr(info, "blob_id", None):
            if info.blob_id != git:
                bad.append(f"{p}: content differs")
        else:
            bad.append(f"{p}: the Hub reported no hash to check")
    return bad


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


SUMMARY = f"{PREFIX}/coverage/summary.csv"


SUMMARY_KEYS = ("day", "series")
DAY_CSV = re.compile(r"^" + re.escape(PREFIX) + r"/coverage/(\d{4}-\d{2}-\d{2})\.csv$")


def _depth_rows(path, day):
    with open(path, newline="") as fh:
        return [dict(r, day=day) for r in csv.DictReader(fh) if r.get("table") == "depth"]


def summary_from_day_files(api):
    """Rebuild the running table from every published v2/coverage/<day>.csv."""
    from huggingface_hub import hf_hub_download
    rows = []
    for f in api.list_repo_files(REPO, repo_type="dataset"):
        m = DAY_CSV.match(f)
        if m:
            rows += _depth_rows(hf_hub_download(REPO, f, repo_type="dataset", token=token()), m.group(1))
    return rows


def add_to_summary(api, day, made):
    """Running table of every day's depth coverage, one row per series per day:
    v2/coverage/summary.csv. Downloads the current one, replaces this day's rows.
    A day with no order-book series leaves the table as it is. If the published
    table is missing or damaged, it is rebuilt from the per-day coverage files."""
    cov = [p for p in made if p.parent.name == "coverage" and p.name == f"{day.isoformat()}.csv"]
    today = _depth_rows(cov[0], day.isoformat()) if cov else []
    if not today:
        return made
    from huggingface_hub import hf_hub_download
    try:
        from huggingface_hub.errors import EntryNotFoundError
    except ImportError:                        # older huggingface_hub
        from huggingface_hub.utils import EntryNotFoundError
    try:
        old = hf_hub_download(REPO, SUMMARY, repo_type="dataset", token=token(), force_download=True)
        with open(old, newline="") as fh:
            rows = list(csv.DictReader(fh))
        if rows and not all(k in rows[0] for k in SUMMARY_KEYS):
            log("summary.csv on Hugging Face is damaged; rebuilding it from the daily coverage files")
            rows = summary_from_day_files(api)
    except EntryNotFoundError:
        rows = summary_from_day_files(api)     # first time: start from whatever days exist
    # Any other error stops the upload, so the table is never rewritten from a partial copy.
    rows = [r for r in rows if r.get("day") != day.isoformat()] + today
    rows.sort(key=lambda r: (r.get("day", ""), r.get("series", "")))
    return made + write_summary(rows)


SUMMARY_PARQUET = f"{PREFIX}/coverage/summary.parquet"


def _typed_column(values):
    """Numbers as float64 when every non-empty value is a number, else text."""
    def num(v):
        try:
            return float(v)
        except (TypeError, ValueError):
            return None
    vals = [None if v in (None, "") else v for v in values]
    nums = [num(v) for v in vals]
    if all(n is not None for n, v in zip(nums, vals) if v is not None) and any(v is not None for v in vals):
        return pa.array(nums, type=pa.float64())
    return pa.array([None if v is None else str(v) for v in vals], type=pa.string())


def write_summary(rows):
    """The running table as CSV (for people) and Parquet (for the Dataset Viewer:
    typed columns, nothing for it to guess)."""
    fields = ["day"] + list(dict.fromkeys(k for r in rows for k in r if k != "day"))
    out = STAGE / SUMMARY
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    cols = {f: (pa.array([r.get(f) or None for r in rows], type=pa.string()) if f in ("day", "series", "table")
                else _typed_column([r.get(f) for r in rows])) for f in fields}
    outp = STAGE / SUMMARY_PARQUET
    pq.write_table(pa.table(cols), outp, compression="zstd")
    return [out, outp]


def republish_summary():
    """Rewrite summary.csv and summary.parquet from the published table (or the day
    files if it is missing or damaged) and upload both. Changes no data."""
    from huggingface_hub import HfApi, hf_hub_download
    api = HfApi(token=token())
    try:
        with open(hf_hub_download(REPO, SUMMARY, repo_type="dataset", token=token(), force_download=True),
                  newline="", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        if not rows or not all(k in rows[0] for k in SUMMARY_KEYS):
            rows = summary_from_day_files(api)
    except Exception:  # noqa: BLE001 - missing or unreadable: rebuild
        rows = summary_from_day_files(api)
    rows.sort(key=lambda r: (r.get("day", ""), r.get("series", "")))
    made = write_summary(rows)
    paths = [p.relative_to(STAGE).as_posix() for p in made]
    api.upload_folder(folder_path=str(STAGE), repo_id=REPO, repo_type="dataset", allow_patterns=paths,
                      commit_message=f"{PREFIX}: coverage summary as CSV and Parquet")
    log(f"republished {', '.join(paths)} ({len(rows)} rows)")


def upload_day(day, made):
    from huggingface_hub import HfApi
    api = HfApi(token=token())
    made = add_to_summary(api, day, made)
    paths = [p.relative_to(STAGE).as_posix() for p in made]
    api.upload_folder(folder_path=str(STAGE), repo_id=REPO, repo_type="dataset",
                      allow_patterns=paths,
                      commit_message=f"{PREFIX}: {day.isoformat()} ({len(made)} files)")
    # Verify every file is there with the right size and the right content.
    bad = verify_remote(api, paths, made)
    if bad:
        # Not recorded as uploaded, so the raw files stay and the next run retries.
        raise RuntimeError(f"{len(bad)} files did not arrive intact on HF, e.g. {bad[:3]}")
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


def planned_note(series, day):
    """' (maintenance announced for 15:00-19:00 UTC)' if the exchange announced any for this day."""
    sys.path.insert(0, str(APP))
    try:
        import maintenance
        lo = datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()
        when = maintenance.on_day(series.split("/")[1], lo, lo + 86400)
    except Exception as e:  # noqa: BLE001 - the report must go out
        return f" (maintenance list unreadable: {e})"
    return f" (maintenance announced for {when} UTC)" if when else ""


def daily_email(subject):
    """One notification per run: what was uploaded, the coverage, and current health."""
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
    ap.add_argument("--republish-summary", action="store_true",
                    help="rewrite v2/coverage/summary.csv and .parquet from what is published; uploads only those")
    ap.add_argument("--coverage-only", action="store_true",
                    help="with --day: rebuild and re-upload only that day's coverage CSV")
    args = ap.parse_args()

    if args.check_token:
        return check_token()
    if args.republish_summary:
        return republish_summary()

    st = load_state()
    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    if args.day:
        days = [date.fromisoformat(args.day)]
        if days[0] > yesterday:
            sys.exit("That day has not finished yet (UTC).")
        if args.coverage_only and days[0].isoformat() not in st["uploaded"]:
            sys.exit("--coverage-only is for a day that is already uploaded")
        if days[0] < START_DAY and not (args.force or args.dry_run or args.coverage_only):
            sys.exit(f"{days[0]} is before {START_DAY}; use --force to upload it anyway.")
    else:
        days, d = [], START_DAY
        while d <= yesterday:
            if d.isoformat() not in st["uploaded"]:
                days.append(d)
            d += timedelta(days=1)

    for day in days:
        if day.isoformat() in st["uploaded"] and not (args.force or args.dry_run or args.coverage_only):
            log(f"{day}: already uploaded, skipping")
            continue
        t0 = time.time()
        if not args.dry_run and not args.coverage_only and day.isoformat() not in st.get("archived", {}):
            archive_day(day, st)
            save_state(st)
        made, cov = build_day(day)
        if not made:
            report(f"{day}: no data on disk")
            continue
        size = sum(p.stat().st_size for p in made)
        depth = [r for r in cov if r["table"] == "depth"]
        worst = min(depth, key=lambda r: r["available_pct"]) if depth else None
        report(f"{day}: {len(made)} files, {size / 1e6:.1f} MB, {len(cov)} series"
            + (f", lowest availability {worst['available_pct']}% ({worst['series']})" if worst else "")
            + f" [{time.time() - t0:.0f}s]")
        if args.dry_run:
            log(f"dry run: files left in {STAGE} for inspection; nothing uploaded")
            continue
        if args.coverage_only:
            made = [p for p in made if p.parent.name == "coverage"]
            sent = upload_day(day, made)
            shutil.rmtree(STAGE, ignore_errors=True)
            report(f"{day}: coverage report replaced on Hugging Face")
            continue
        # Before the day is marked done: after that, an old notice whose file is gone may be forgotten.
        notes = {r["series"]: planned_note(r["series"], day) for r in depth}
        sent = upload_day(day, made)
        st["uploaded"][day.isoformat()] = {"files": len(made), "bytes": sent,
                                           "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        save_state(st)
        shutil.rmtree(STAGE, ignore_errors=True)
        report(f"{day}: uploaded and verified, sizes and checksums ({sent / 1e6:.1f} MB)")
        bad = sorted((r for r in depth if r["available_pct"] < 99.9), key=lambda r: r["available_pct"])
        for r in bad[:10]:
            report(f"   OUTAGE {r['series']}: {r['available_pct']}% available, {r['outages']} outages, "
                   f"longest {r['longest_outage_s']}s" + notes[r["series"]])
        if depth and not bad:
            report("   every depth series at 99.9% availability or better (no real outages)")
        quiet_total = sum(r["quiet_s"] for r in depth)
        if quiet_total:
            q = max(depth, key=lambda r: r["quiet_s"])
            report(f"   quiet (book unchanged, not missing): {quiet_total / 3600:.1f} h across all series, "
                   f"most on {q['series']} ({q['quiet_s'] / 3600:.1f} h)")
        delayed = [r for r in depth if r["delay_max_s"] not in ("", None) and r["delay_max_s"] >= 5]
        if delayed:
            w = max(delayed, key=lambda r: r["delay_max_s"])
            report(f"   late delivery (nothing lost): {len(delayed)} series had messages >= 5 s late, "
                   f"worst {w['delay_max_s']} s on {w['series']}")
        early = [r for r in depth if r["delay_min_s"] not in ("", None) and r["delay_min_s"] < 0]
        if early:
            w = min(early, key=lambda r: r["delay_min_s"])
            report(f"   CLOCK: {len(early)} series had messages received before the exchange says it sent them, "
                   f"worst {w['delay_min_s']} s on {w['series']}")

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
