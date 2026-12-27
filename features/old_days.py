#!/usr/bin/env python3
"""Features for the days before the nightly job began, from the raw files on Hugging Face.

Same code, checks and upload as the nightly job (features_daily.py); only the source
differs. For each old day: download one series, build it, delete the download, next
series; then publish the day in one commit. Runs for a few days in the background:

  * stands still from 00:15 to 01:20 UTC and whenever the nightly raw upload or the
    nightly features job is running;
  * remembers what is done, down to the series, so it can be stopped at any time;
  * reads the public raw dataset only, and never touches the collector's files.

Newest stretch first, each from its first day to its last, because a day carries on
from the book of the day before.

  old_days.py                     do everything that is left
  old_days.py --plan              show what would be done; download and upload nothing
  old_days.py --check 2026-12-16  build one day from Hugging Face and compare it with the
                                  nightly job's own files; upload nothing
  old_days.py --compare 2026-12-16
                                  build one day with the installed package and say, column by
                                  column, how it differs from what is published; upload nothing
  old_days.py --rebuild --until 2026-12-23 [--since 2026-12-07]
                                  build and publish again every day before --until (and from
                                  --since, if given: the first day of a stretch of recording)
                                  after a package change, replacing the published files; its own
                                  record, so it can be stopped and started again. A day where a
                                  series fails to build stops it there, to be built again.
"""
import argparse
import functools
import hashlib
import json
import os
import re
import shutil
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

APP = Path(__file__).resolve().parent


def _parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter,
                                 allow_abbrev=False)
    ap.add_argument("--plan", action="store_true")
    ap.add_argument("--check", type=date.fromisoformat, metavar="DAY")
    ap.add_argument("--compare", type=date.fromisoformat, metavar="DAY")
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--until", type=date.fromisoformat, metavar="DAY", help="with --rebuild: first day NOT rebuilt")
    ap.add_argument("--since", type=date.fromisoformat, metavar="DAY", help="with --rebuild: first day rebuilt")
    ap.add_argument("--series", nargs="+", help="with --check or --compare")
    ap.add_argument("--verify", action="store_true",
                    help="check every day as published: each series built, 1,440 rows, no crossed books (reads only)")
    return ap


# The mode decides the work folder, so it is read (by argparse, the same way main() reads
# it) before anything else: a folder is wiped at the start of --check and --compare.
ARGS = _parser().parse_args() if __name__ == "__main__" else argparse.Namespace(
    plan=False, check=None, compare=None, rebuild=False, until=None, since=None, series=None, verify=False)
NIGHTLY = Path(os.environ.get("FEATURES_DIR", Path.home() / "features"))
# each mode has its own work folder and record of days done
OLD = NIGHTLY / ("old_check" if ARGS.check else "compare" if ARGS.compare else "rebuild" if ARGS.rebuild else "old")
DOWN = OLD / "download"
os.environ["FEATURES_DIR"], os.environ["FEATURES_SRC"] = str(OLD), str(DOWN / "v2")
sys.path.insert(0, str(APP))
import features_daily as fd  # noqa: E402  (reads the two settings above)

RAW = "Goooddy/crypto-lob-stream"
DAYFILE = re.compile(r"^v2/([^/]+)/([^/]+)/(.+)/(\d{4}-\d{2}-\d{2})\.parquet$")
TABLES = ("depth", "snapshots", "trades", "funding", "open_interest", "liquidations")
QUIET = ((0, 15), (1, 20))          # UTC; the raw upload starts 00:30, the features job 01:15
NIGHTLY_JOBS = ("lob-upload.service", "lob-features.service")
KRAKEN_LOOKBACK = 7                 # days to look back for Kraken's last full book
MIN_FREE_GB = 15
TELL_EVERY = 10                     # days between messages to the phone
CHECK_SERIES = ["binance.SOLUSDT", "bybit.SOLUSDT", "okx.SOLUSDT", "coinbase.SOLUSD", "kraken.SOLUSD",
                "binance_futures.SOLUSDT", "bybit_linear.SOLUSDT", "okx_swap.SOLUSDT"]


def retry(what, fn, tries=6):
    for i in range(tries):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001 - network trouble of any kind: wait and try again
            if i == tries - 1:
                raise
            fd.log(f"{what}: {type(e).__name__}, trying again in {30 * 2 ** i} s")
            time.sleep(30 * 2 ** i)


def series_id(s):
    """The one spelling of a series (kraken.BTC/USD and okx.BTC-USDT become kraken.BTCUSD and
    okx.BTCUSDT), whichever way it is written."""
    from crypto_lob_stream.venues import canonical_series
    venue, _, symbol = s.partition(".")
    return canonical_series(f"{venue}.{symbol.replace('-', '')}" if venue == "okx" else s)


def listing():
    """{day: {series: {table: (path, bytes, sha256)}}} of the raw files on the Hub."""
    from crypto_lob_stream.venues import FEATURE_VENUES
    from huggingface_hub import HfApi
    out = {}
    for e in retry("list of raw files", lambda: list(HfApi(token=False).list_repo_tree(
            RAW, path_in_repo="v2", recursive=True, expand=False, repo_type="dataset"))):
        m = DAYFILE.match(e.path)
        if not m or m.group(1) not in TABLES or m.group(2) not in FEATURE_VENUES:
            continue
        table, venue, asset, day = m.groups()
        sid = series_id(f"{venue}.{asset}")
        lfs = getattr(e, "lfs", None)
        out.setdefault(date.fromisoformat(day), {}).setdefault(sid, {})[table] = (
            e.path, e.size, getattr(lfs, "sha256", None))
    return out


def buildable(files, day):
    """Series with order-book updates and trades that day (20 to 26 Aug has snapshots only)."""
    from crypto_lob_stream.venues import FEATURE_VENUES
    s = [sid for sid, t in files.get(day, {}).items() if "depth" in t and "trades" in t]
    return sorted(s, key=lambda x: (FEATURE_VENUES.index(x.partition(".")[0]), x))


def old_days(files, until=None, since=None):
    """Every buildable day before the nightly job began (or from ``since`` to before
    ``until``), newest stretch first."""
    stretches = []
    for d in sorted(d for d in files if (since or date.min) <= d < (until or fd.START_DAY) and buildable(files, d)):
        if stretches and d - stretches[-1][-1] == timedelta(days=1):
            stretches[-1].append(d)
        else:
            stretches.append([d])
    return [d for s in reversed(stretches) for d in s]


def stretch_starts(files):
    """Days whose day before has no book: a build there starts afresh, as it did when published.
    A day inside a stretch carries on from the book of the day before."""
    return sorted(d for d in files if buildable(files, d) and not buildable(files, d - timedelta(days=1)))


class BadSince(ValueError):
    pass


def check_since(files, since):
    starts = stretch_starts(files)
    if since and since not in starts:
        before = [d for d in starts if d < since][-1:]
        after = [d for d in starts if d > since][:1]
        near = ", ".join(map(str, before + after)) or "none"
        raise BadSince(f"--since {since} is inside a stretch of recording: built alone it would have no book from "
                         f"the day before, and good published files would be withdrawn. Start where a stretch "
                         f"starts: {near}")


def wait_turn():
    """Return once neither nightly job is running nor about to."""
    said = False
    while True:
        now = datetime.now(timezone.utc)
        if not (QUIET[0] <= (now.hour, now.minute) < QUIET[1] or any(fd.upload_running(j) for j in NIGHTLY_JOBS)):
            if said:
                fd.log("nightly jobs finished; carrying on")
            return
        if not said:
            fd.log("waiting for the nightly jobs")
            said = True
        time.sleep(60)


def needed(files, sid, day):
    """Files to download to build this series on this day."""
    get = lambda d: files.get(d, {}).get(sid, {})  # noqa: E731
    first = day if fd.chained(sid, day) else day - timedelta(days=1)
    want = list(get(day).values()) + (list(get(first).values()) if first != day else [])
    if sid.startswith("kraken."):
        # Kraken's book is replayed from its last full copy before the first day
        back = []
        for i in range(1, KRAKEN_LOOKBACK + 1):
            t = get(first - timedelta(days=i))
            back += [t[k] for k in ("depth", "snapshots") if k in t]
            if "snapshots" in t:
                want += back
                break
    return want


def fetch(files, sid, day):
    from huggingface_hub import hf_hub_download
    wait_turn()
    shutil.rmtree(DOWN, ignore_errors=True)
    DOWN.mkdir(parents=True)
    if shutil.disk_usage(DOWN).free < MIN_FREE_GB * 1e9:
        raise RuntimeError(f"less than {MIN_FREE_GB} GB free on disk; stopped so the collector keeps its space")

    def one(path, size, sha):
        p = Path(hf_hub_download(RAW, path, repo_type="dataset", local_dir=DOWN, token=False))
        ok = p.stat().st_size == size
        if ok and sha:
            with open(p, "rb") as fh:
                h = hashlib.sha256()
                for b in iter(lambda: fh.read(1 << 20), b""):
                    h.update(b)
            ok = h.hexdigest() == sha
        if not ok:
            p.unlink()
            shutil.rmtree(DOWN / ".cache", ignore_errors=True)
            raise RuntimeError(f"{path} arrived damaged")
    for f in needed(files, sid, day):
        retry(f[0], lambda f=f: one(*f))


@functools.lru_cache(maxsize=1)
def package_version():
    """Read once per run: an install under a running job must not change what it reports."""
    from importlib.metadata import version
    return version("crypto-lob-stream")


def work_key(rebuild):
    """What the work folder was made for: the package, and the job. Not a rebuild's dates:
    --since always starts a stretch, so work under the same package is good whatever the
    dates, and clearing it would leave a stopped day without the book of the day before."""
    return f"{package_version()} {'rebuild' if rebuild else 'old'}"


def done_already(st, day, rebuild):
    """A rebuilt day counts as done only if this package version built it: the next
    package change rebuilds it again (a restart of the same rebuild still resumes)."""
    entry = st["done"].get(str(day))
    return entry is not None and (not rebuild or entry.get("package") == package_version())


def fresh_work_for(key, rebuild=True):
    """Work left under another package version (series already built for a day stopped part
    way, and the book carried from day to day) is not reused: it would be published as this
    version's. A rebuild clears it and starts the day
    again; the old-days job refuses, as its finished days can't be built again by it."""
    mark = fd.WORK / "package"
    if mark.exists() and mark.read_text().strip() == key:
        return False
    had = fd.WORK.exists() and any(p.name != "package" for p in fd.WORK.iterdir())
    if had and not rebuild:
        made_by = mark.read_text().strip() if mark.exists() else "an earlier package"
        raise RuntimeError(f"work left by {made_by} in {fd.WORK}; the old-days job can't carry on across a "
                           f"package change: use --rebuild (setup.sh --rebuild-on), or clear that folder")
    shutil.rmtree(fd.WORK, ignore_errors=True)
    fd.WORK.mkdir(parents=True)
    mark.write_text(key)
    return had


def _stretches(days):
    """old_days' order (newest stretch first, each from its first day) back into stretches."""
    out = []
    for d in days:
        if out and d - out[-1][-1] == timedelta(days=1):
            out[-1].append(d)
        else:
            out.append([d])
    return out


def _built_on(sid, day):
    """Built for that day in this work folder, and recorded as such."""
    if not all(p.exists() for p in fd.paths(sid, day).values()):
        return False
    try:
        rows = json.loads((fd.WORK / "quality" / f"{day}.partial.json").read_text())
    except (FileNotFoundError, ValueError):
        rows = {}
    return rows.get(sid, {}).get("status") == "ok" or fd.built_mark(sid, day).exists()


def carries_on(files, prev, day):
    """Every series of ``day`` that also had a book on ``prev`` either is built already or can
    carry on from ``prev`` here (its book and last hours are in the work folder)."""
    before = set(buildable(files, prev))
    return all(_built_on(sid, day) or fd.chained(sid, day) for sid in buildable(files, day) if sid in before)


def stretch_days(files, st, stretch, clear=False):
    """The days of one stretch to rebuild. If its first day not done can't carry on from the
    day before (a finished rebuild dropped its work, or another stretch's start replaced its
    raw hours), the whole stretch, from its first day, so no day is built without the book of
    the day before. ``clear`` also deletes the stretch's leftover work; without it this only
    reads, for --plan."""
    left = [d for d in stretch if not done_already(st, d, True)]
    if not left:
        return []
    j = stretch.index(left[0])
    if j and not carries_on(files, stretch[j - 1], left[0]):
        if clear:
            fd.log(f"{left[0]} can't carry on from {stretch[j - 1]} here: rebuilding from {stretch[0]}")
            for d in stretch:                                   # nothing of this stretch is reused
                (fd.WORK / "quality" / f"{d}.partial.json").unlink(missing_ok=True)
                for k in ("features", "book_state", "extra_state"):
                    for p in (fd.WORK / k).glob(f"*/{d}.*"):
                        p.unlink()
        return list(stretch)
    return left


def rebuild_days(files, st, until, since):
    """Every day a rebuild would build now, newest stretch first (read only: for --plan and
    the count; run_all decides each stretch again when it gets to it)."""
    return [d for stretch in _stretches(old_days(files, until, since)) for d in stretch_days(files, st, stretch)]


def run_all(files, send, until=None, since=None):
    check_since(files, since)
    if fresh_work_for(work_key(bool(until)), rebuild=bool(until)):
        fd.log("work from another package version cleared; days stopped part way start again")
    st, told, problems = fd.load_state(), [], []
    if until:
        planned = rebuild_days(files, st, until, since)
        # each stretch's days are decided again when it is reached: a newer stretch built first
        # may have replaced the raw hours an older one's resumed day was to carry on from
        batches = [lambda stretch=stretch: stretch_days(files, st, stretch, clear=True)
                   for stretch in _stretches(old_days(files, until, since))]
    else:
        planned = [d for d in old_days(files) if not done_already(st, d, False)]
        batches = [lambda: planned]
    fd.log(f"{len(planned)} {'days to rebuild' if until else 'old days to do'}")
    built = 0
    for batch in batches:
        for day in batch():
            told, problems = one_day(files, send, st, day, until, told, problems)
            built += 1
            if len(told) == TELL_EVERY:
                send(f"old features: about {max(len(planned) - built, 0)} days left", "\n".join(told + problems))
                told, problems = [], []
    shutil.rmtree(DOWN, ignore_errors=True)
    if built:
        send("old features: ALL DONE", "\n".join(told + problems))
        shutil.rmtree(fd.WORK, ignore_errors=True)   # everything is published; only the record of days stays


def one_day(files, send, st, day, until, told, problems):
    t0 = time.time()
    rows = fd.build_day(day, series=buildable(files, day), prepare=lambda s, d: fetch(files, s, d))
    failed = [r for r in rows if r.get("status") == "error"]
    if until and failed:
        # A series that failed to build (killed for memory, say) is not a series that
        # failed its checks. The next day carries on from this one, so stop here: the day
        # stays as published, its work is kept, and the retry builds this same day again.
        fd.log(f"{day}: {len(failed)} series failed to build; stopped, the day is left as published")
        problems += [f"   NOT REBUILT {day}: {r['series']} failed ({r.get('detail')})" for r in failed]
        shutil.rmtree(DOWN, ignore_errors=True)
        send("features rebuild: stopped at a day that failed to build", "\n".join(told + problems))
        raise RuntimeError(f"{day} not rebuilt ({len(failed)} series failed to build); trying it again later")
    good = [r for r in rows if r.get("published")]
    made = fd.stage(day, rows)                   # a day with no good series still gets its quality file
    wait_turn()
    size = retry(f"upload of {day}", lambda: fd.upload(day, made))
    if until:
        gone = retry(f"clean-up of {day}", lambda: withdraw_stale(day, made))
        problems += [f"   WITHDRAWN {day} {g} (published before, not passed now)" for g in gone]
    st["done"][str(day)] = {"series": len(good), "bytes": size, "package": package_version(),
                            "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    fd.save_state(st)
    shutil.rmtree(fd.STAGE, ignore_errors=True)
    fd.cleanup(day)
    line = f"{day}: {len(good)} of {len(rows)} series, {size / 1e6:.1f} MB, {(time.time() - t0) / 60:.0f} min"
    fd.log(line)
    told.append(line)
    problems += [f"   NOT PUBLISHED {day} {r['series']}: {r.get('detail')}" for r in rows if not r.get("published")]
    return told, problems


def withdraw_stale(day, made):
    """After a rebuild: take down a day's series files that the rebuild did not publish
    (the new build judged their book unusable), so no file from the old build is left."""
    from huggingface_hub import HfApi
    api = HfApi(token=fd.TOKEN.read_text().strip())
    now = {p.relative_to(fd.STAGE).as_posix() for p in made}
    stale = [e.path for kind in ("spot", "perpetuals")
             for e in retry(f"list of {kind}", lambda kind=kind: list(api.list_repo_tree(
                 fd.REPO, path_in_repo=kind, recursive=True, repo_type="dataset")))
             if e.path.endswith(f"/{day}.parquet") and e.path not in now]
    if stale:
        api.delete_files(repo_id=fd.REPO, delete_patterns=stale, repo_type="dataset",
                         commit_message=f"{day}: withdraw {len(stale)} series the rebuild did not pass")
    return stale


def published_path(sid, day):
    venue, symbol = sid.split(".", 1)
    return f"{'perpetuals' if venue in fd.SCHEMA['perpetual_exchanges'] else 'spot'}/{venue}/{symbol}/{day}.parquet"


def verify(files, until=None, since=None):
    """Every day as it is published now, for the last box of a rebuild: built by this package,
    each series in the day's quality file, every published file there with 1,440 rows and its
    book not crossed beyond the limit, and nothing withheld still published. Reads only."""
    import tempfile
    import polars as pl
    import pyarrow.parquet as pq
    from huggingface_hub import HfApi, HfFileSystem, hf_hub_download
    st, rebuild = fd.load_state(), ARGS.rebuild
    have = {e.path for e in retry("list of features files", lambda: list(HfApi(token=False).list_repo_tree(
        fd.REPO, recursive=True, expand=False, repo_type="dataset")))}
    hub, days, bad = HfFileSystem(token=False), sorted(old_days(files, until, since)), []
    with tempfile.TemporaryDirectory() as tmp:
        for d in days:
            problems, held = [], []
            if not done_already(st, d, rebuild):
                problems.append("not built by " + (f"crypto-lob-stream {package_version()}" if rebuild else "the old-days job"))
            q = f"quality/{d}.parquet"
            if q not in have:
                problems.append("no quality file")
                rows = {}
            else:
                rows = {series_id(r["series"]): r for r in pl.read_parquet(retry(
                    f"quality of {d}", lambda: hf_hub_download(fd.REPO, q, repo_type="dataset", local_dir=tmp,
                                                                token=False))).iter_rows(named=True)}
            want = buildable(files, d)
            on_hub = {p: series_id(".".join(p.split("/")[1:3])) for p in have
                      if p.split("/")[0] in ("spot", "perpetuals") and p.endswith(f"/{d}.parquet")}
            published = 0
            if q in have:                                   # an empty quality file fails every series
                for sid in want:
                    r = rows.get(sid)
                    if r is None:
                        problems.append(f"{sid}: not in the quality file")
                    elif r["status"] != "ok":
                        problems.append(f"{sid}: {r['status']} {r.get('detail') or ''}".rstrip())
                    elif not r["published"]:
                        held.append(sid)
                    elif published_path(sid, d) not in on_hub:
                        problems.append(f"{sid}: passed but its file is missing")
                for path, sid in sorted(on_hub.items()):    # every file on the hub, expected or not
                    r = rows.get(sid)
                    if r is None:
                        problems.append(f"{path}: published, but not in the quality file")
                        continue
                    if not (r["status"] == "ok" and r["published"]):
                        problems.append(f"{sid}: withheld ({r.get('detail')}) but its file is still published")
                        continue
                    if sid not in want:                     # a passing row the raw data can't explain
                        problems.append(f"{sid}: published and passed, but the raw data has no such series that day")
                        continue
                    published += 1
                    n = retry(f"{path} rows", lambda: pq.ParquetFile(hub.open(f"datasets/{fd.REPO}/{path}")).metadata.num_rows)
                    if n != fd.MINUTES:
                        problems.append(f"{sid}: {n} rows, not {fd.MINUTES}")
                    if (r["book_crossed"] or 0) > fd.MAX_CROSSED:
                        problems.append(f"{sid}: book crossed {r['book_crossed']:.1%} of the time")
            line = f"{d}: {published} of {len(want)} series published"
            line += f", withheld: {', '.join(held)}" if held else ""
            print(line + "".join(f"\n    PROBLEM {p}" for p in problems), flush=True)
            if problems:
                bad.append(d)
    print(f"{len(days)} days checked: " + (f"PROBLEMS on {len(bad)} ({', '.join(map(str, bad))})" if bad
                                           else "every day as it should be"))
    return 1 if bad else 0


def check(files, day, series):
    """Built from Hugging Face = built from the collector's own files?"""
    import polars as pl
    shutil.rmtree(OLD, ignore_errors=True)
    fd.WORK.mkdir(parents=True)
    worst = 0
    for sid in series:
        theirs = NIGHTLY / "work" / "features" / sid / f"{day}.parquet"
        if not theirs.exists():
            print(f"{sid}: the nightly job has no file for {day} here; skipped")
            continue
        fetch(files, sid, day)
        r = fd.run_series(sid, day)
        if r["status"] != "ok":
            print(f"{sid}: FAILED {r.get('detail')}", flush=True)
            worst = 1
            continue
        a, b = pl.read_parquet(fd.paths(sid, day)["features"]), pl.read_parquet(theirs)
        bad = [c for c in b.columns if c not in a.columns or not _same(a[c], b[c])]
        worst = worst or bool(bad)
        print(f"{sid}: " + (f"DIFFERENT in {len(bad)} columns, e.g. {bad[:6]}" if bad or a.shape != b.shape
                            else f"same ({b.width} columns, {b.height} minutes)") + f"  {r['seconds']} s", flush=True)
    shutil.rmtree(OLD, ignore_errors=True)
    return worst


def _not_found(e):
    return type(e).__name__ in ("EntryNotFoundError", "RemoteEntryNotFoundError")


def _published(rel, into):
    """A published file, or None if the dataset has none. Network trouble is retried, then raised."""
    from huggingface_hub import hf_hub_download

    def get():
        try:
            return Path(hf_hub_download(fd.REPO, rel, repo_type="dataset", local_dir=into, token=False))
        except Exception as e:  # noqa: BLE001 - only "not there" means not published
            if _not_found(e):
                return None
            raise
    return retry(rel, get)


def _built_afresh(day, into):
    """{series: whether the published build of that day started afresh}, from its quality report."""
    import polars as pl
    for name in (f"quality/{day}.parquet", f"quality/{day}.csv"):
        p = _published(name, into)
        if p is not None:
            q = pl.read_parquet(p) if p.suffix == ".parquet" else pl.read_csv(p, infer_schema=False)
            return {r["series"]: str(r["from_previous_day"]) not in ("True", "true", "1")
                    for r in q.select("series", "from_previous_day").to_dicts()}
    return {}


def compare(files, day, series):
    """How a day built with the installed package differs from the published one, column
    by column: share of minutes changed, newly empty or newly filled, largest change.
    Only where the published build started that day afresh: one that carried on from the
    day before can't be matched by building the day alone. Returns 1 if any series could
    not be compared."""
    import polars as pl
    shutil.rmtree(OLD, ignore_errors=True)
    fd.WORK.mkdir(parents=True)
    pub, worst = OLD / "published", 0
    try:
        afresh = _built_afresh(day, pub)
    except Exception as e:  # noqa: BLE001 - reported, and the run counts as failed
        print(f"quality report of {day} could not be read ({type(e).__name__}: {e})", flush=True)
        shutil.rmtree(OLD, ignore_errors=True)
        return 1
    starts = ", ".join(map(str, stretch_starts(files)[-3:])) or "the first day of a stretch"
    for sid in (series_id(s) for s in series):
        venue, symbol = sid.split(".", 1)
        kind = "perpetuals" if venue in fd.SCHEMA["perpetual_exchanges"] else "spot"
        if sid not in afresh:
            print(f"{sid}: nothing published for {day}; skipped", flush=True)
            continue
        if not afresh[sid]:
            print(f"{sid}: the published {day} carried on from the day before, so building the day alone would "
                  f"differ for that reason alone. Compare a day it started afresh, e.g. {starts}", flush=True)
            worst = 1
            continue
        try:
            theirs = _published(f"{kind}/{venue}/{symbol}/{day}.parquet", pub)
            if theirs is None:
                print(f"{sid}: in the quality report but no file published for {day}; skipped", flush=True)
                continue
            fetch(files, sid, day)
            r = fd.run_series(sid, day)
        except Exception as e:  # noqa: BLE001 - reported, and the run counts as failed
            print(f"{sid}: FAILED {type(e).__name__}: {e}", flush=True)
            worst = 1
            continue
        if r["status"] != "ok":
            print(f"{sid}: FAILED {r.get('detail')}", flush=True)
            worst = 1
            continue
        a, b = pl.read_parquet(fd.paths(sid, day)["features"]), pl.read_parquet(theirs)
        print(f"\n{sid} ({a.width} columns now, {b.width} published)", flush=True)
        if a.height != b.height:
            print(f"  the published file has {b.height} minutes, the new build {a.height}: "
                  f"not compared column by column", flush=True)
            continue
        new = [c for c in a.columns if c not in b.columns]
        gone = [c for c in b.columns if c not in a.columns]
        if new or gone:
            print(f"  new columns: {new or '-'}; columns gone: {gone or '-'}")
        for c in [c for c in b.columns if c in a.columns]:
            x, y = a[c], b[c]
            filled, emptied = int((x.is_not_null() & y.is_null()).sum()), int((x.is_null() & y.is_not_null()).sum())
            both = x.is_not_null() & y.is_not_null()
            if x.dtype.is_numeric() and y.dtype.is_numeric():
                d = (x.cast(pl.Float64) - y.cast(pl.Float64)).abs()
                tol = 1e-9 * y.cast(pl.Float64).abs().clip(1e-6)
                changed = int((both & (d > tol)).sum())
                big = d.filter(both).max() if changed else 0
            else:
                changed, big = int((both & (x != y)).sum()), None
            if filled or emptied or changed:
                print(f"  {c:<34} changed {changed:>4}  filled {filled:>4}  emptied {emptied:>4}"
                      + (f"  largest change {big:.6g}" if isinstance(big, float) and changed else ""), flush=True)
    shutil.rmtree(OLD, ignore_errors=True)
    return worst


def _same(x, y):
    if x.len() != y.len() or (x.is_null() != y.is_null()).any():
        return False
    if x.dtype.is_float():
        return not ((x - y).abs() > 1e-9 * y.abs().clip(1e-6)).fill_null(False).any()
    return x.equals(y, null_equal=True)


def main():
    a = ARGS
    a.series = a.series or CHECK_SERIES
    if a.rebuild and not a.until:
        _parser().error("--rebuild needs --until (the first day the nightly job builds with the new package)")
    if a.rebuild and a.since and a.since >= a.until:
        _parser().error("--since must be before --until")
    if a.rebuild and a.since and a.plan:
        try:
            check_since(listing(), a.since)
        except BadSince as e:
            _parser().error(str(e))
    if a.verify:
        sys.exit(verify(listing(), *((a.until, a.since) if a.rebuild else (None, None))))
    if a.check:
        sys.exit(check(listing(), a.check, a.series))
    if a.compare:
        sys.exit(compare(listing(), a.compare, a.series))
    if a.plan:
        files, total = listing(), 0
        st = fd.load_state()
        todo = set(rebuild_days(files, st, a.until, a.since)) if a.rebuild else None   # as a run would choose
        for d in old_days(files, *((a.until, a.since) if a.rebuild else (None, None))):
            s = buildable(files, d)
            gb = sum(f[1] for x in s for f in files[d][x].values()) / 1e9
            done = d not in todo if a.rebuild else done_already(st, d, False)
            total += 0 if done else gb
            print(f"{d}  {len(s):>2} series  {gb:5.2f} GB" + ("  done" if done else ""))
        print(f"{len(old_days(files, *((a.until, a.since) if a.rebuild else (None, None))))} days, {total:.0f} GB still to read")
        return
    fd.WORK.mkdir(parents=True, exist_ok=True)
    send = fd.collector_module("notify").send
    try:
        run_all(listing(), send, *((a.until, a.since) if a.rebuild else (None, None)))
    except BadSince as e:
        fd.log(f"NOT STARTED: {e}")
        send("PROBLEM: features rebuild not started", f"{e}\nNot tried again: set it up with a --since that starts a stretch.")
        sys.exit(2)                                           # the unit doesn't restart on 2
    except Exception as e:
        fd.log(f"FAILED: {type(e).__name__}: {e}")
        send("PROBLEM: " + ("features rebuild" if a.rebuild else "old features") + " stopped", f"{type(e).__name__}: {e}\nIt tries again in an hour; nothing is lost.")
        raise


if __name__ == "__main__":
    main()
