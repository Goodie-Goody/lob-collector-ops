"""The job for the days before the nightly one, from the raw files on (a fake) Hugging Face.
Runs after test_1, whose files it is compared with."""
import json
from datetime import date
import os
import shutil
import signal
import sys

import polars as pl
from conftest import DAYS, SERIES, digest


def test_plan_skips_days_without_a_book(world):
    out = world.run("old_days.py", "--plan").stdout
    assert "2026-12-10" not in out and "2026-12-14   3 series" in out and "2 days" in out


def test_same_result_from_hugging_face_as_from_our_own_files(world):
    r = world.run("old_days.py", "--check", "2026-12-16", "--series", *SERIES)
    assert r.returncode == 0 and r.stdout.count(": same (") == len(SERIES), r.stdout + r.stderr


def test_carries_on_after_a_crash_and_a_damaged_download(world):
    p = world.start("old_days.py")
    for line in p.stdout:
        if " ok " in line:                                         # one series done: pull the plug
            os.killpg(p.pid, signal.SIGKILL)
            break
    p.wait()
    (world.hub / "damage_download").touch()
    r = world.run("old_days.py")
    assert r.returncode == 0, r.stdout + r.stderr
    assert "trying again" in r.stdout and "ALL DONE" in r.stdout
    assert list(json.loads((world.features / "old" / "state.json").read_text())["done"]) == ["2026-12-14", "2026-12-15"]
    for d in DAYS[:2]:
        for sid in SERIES:
            assert pl.read_parquet(world.file(sid, d)).height == 1440


def test_leaves_nothing_behind(world):
    assert [p.name for p in (world.features / "old").iterdir()] == ["state.json"]
    assert digest(world.collector / "data") == world.before


def test_compare_names_the_columns_that_changed(world):
    f = world.file("binance.BTCUSDT", DAYS[2])
    keep = f.read_bytes()
    try:
        pl.read_parquet(f).with_columns(pl.col("close") * 2).write_parquet(f)   # as if built differently
        r = world.run("old_days.py", "--compare", str(DAYS[2]), "--series", *SERIES)
    finally:
        f.write_bytes(keep)
    assert r.returncode == 0, r.stdout + r.stderr
    assert r.stdout.count("columns now") == len(SERIES)
    lines = [x for x in r.stdout.splitlines() if "changed" in x]
    assert len(lines) == 1 and lines[0].split()[0] == "close", r.stdout
    assert not (world.features / "compare").exists()


def test_rebuild_replaces_every_day_and_withdraws_what_no_longer_passes(world):
    stale = world.published / "spot" / "binance" / "ETHUSDT" / f"{DAYS[0]}.parquet"
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_bytes(world.file("binance.BTCUSDT", DAYS[0]).read_bytes())    # left from an older build
    spoilt = world.file("kraken.BTCUSD", DAYS[1])
    pl.read_parquet(spoilt).head(5).write_parquet(spoilt)
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]))
    assert r.returncode == 0, r.stdout + r.stderr
    assert not stale.exists() and "WITHDRAWN" in r.stdout
    assert pl.read_parquet(spoilt).height == 1440
    done = json.loads((world.features / "rebuild" / "state.json").read_text())["done"]
    assert sorted(done) == [str(DAYS[0]), str(DAYS[1])]
    assert digest(world.collector / "data") == world.before


def test_rebuild_needs_a_last_day(world):
    r = world.run("old_days.py", "--rebuild")
    assert r.returncode != 0 and "--until" in r.stderr


def test_rebuild_starts_only_where_a_stretch_starts(world):
    """A day inside a stretch carries on from the book of the day before: rebuilt alone, it
    would have no book and the published files would be withdrawn."""
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]), "--since", str(DAYS[1]), "--plan")
    assert r.returncode != 0 and str(DAYS[0]) in r.stderr, r.stdout + r.stderr       # names where it can start
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]), "--since", str(DAYS[0]), "--plan")
    assert r.returncode == 0 and str(DAYS[0]) in r.stdout, r.stdout + r.stderr


def test_a_mode_written_with_an_equals_sign_still_gets_its_own_folder(world):
    keep = world.features / "old" / "state.json"
    before = keep.read_text()
    r = world.run("old_days.py", f"--compare={DAYS[2]}", "--series", SERIES[0])
    assert r.returncode == 0, r.stdout + r.stderr
    assert keep.read_text() == before                                  # the old-days record is untouched
    r = world.run("old_days.py", "--reb", "--until", str(DAYS[2]))     # no abbreviations: one name, one folder
    assert r.returncode != 0


def test_a_rebuilt_day_is_done_only_for_the_package_that_built_it(world):
    st = world.features / "rebuild" / "state.json"
    record = json.loads(st.read_text())
    plan = lambda: world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]), "--plan").stdout  # noqa: E731
    assert plan().count("  done") == 2
    for d in record["done"].values():
        d["package"] = "0.0.1"                                          # built by an older package
    st.write_text(json.dumps(record))
    assert plan().count("  done") == 0


def test_a_series_that_fails_to_build_leaves_the_day_as_published(world, monkeypatch, tmp_path):
    import importlib.util
    import pytest
    monkeypatch.setenv("FEATURES_DIR", str(tmp_path))
    monkeypatch.setenv("COLLECTOR_DIR", str(world.collector))
    monkeypatch.syspath_prepend(str(world.features))
    monkeypatch.delitem(sys.modules, "features_daily", raising=False)
    spec = importlib.util.spec_from_file_location("old_days_t", world.features / "old_days.py")
    od = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(od)
    calls = []
    monkeypatch.setattr(od.fd, "build_day", lambda day, **k: [
        {"series": SERIES[0], "status": "ok", "published": True},
        {"series": SERIES[1], "status": "error", "published": False, "detail": "killed (out of memory?)"}])
    for name in ("stage", "upload", "save_state"):
        monkeypatch.setattr(od.fd, name, lambda *a, n=name: calls.append(n))
    monkeypatch.setattr(od, "withdraw_stale", lambda *a: calls.append("withdraw"))
    monkeypatch.setattr(od, "wait_turn", lambda: None)
    files = {DAYS[0]: {sid: {"depth": 1, "trades": 1} for sid in SERIES}}
    sent = []
    with pytest.raises(RuntimeError, match="not rebuilt"):
        od.run_all(files, lambda s, b: sent.append(s + b), until=DAYS[2])
    assert calls == [] and "NOT REBUILT" in "".join(sent)


def test_work_from_another_package_version_is_not_reused(world, monkeypatch, tmp_path):
    import importlib.util
    import pytest
    monkeypatch.setenv("FEATURES_DIR", str(tmp_path))
    monkeypatch.setenv("COLLECTOR_DIR", str(world.collector))
    monkeypatch.syspath_prepend(str(world.features))
    monkeypatch.delitem(sys.modules, "features_daily", raising=False)   # read the settings above afresh
    spec = importlib.util.spec_from_file_location("old_days_v", world.features / "old_days.py")
    od = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(od)
    partial = od.fd.WORK / "quality" / f"{DAYS[0]}.partial.json"     # a day stopped part way, by 0.0.1
    partial.parent.mkdir(parents=True)
    partial.write_text(json.dumps({SERIES[0]: {"status": "ok"}}))
    (od.fd.WORK / "package").write_text("0.0.1")
    seen = []

    def build_day(day, **k):
        seen.append(partial.exists())
        raise KeyboardInterrupt
    monkeypatch.setattr(od.fd, "build_day", build_day)
    files = {DAYS[0]: {sid: {"depth": 1, "trades": 1} for sid in SERIES}}
    with pytest.raises(KeyboardInterrupt):
        od.run_all(files, lambda s, b: None, until=DAYS[2])
    assert seen == [False]                                              # cleared before building
    assert (od.fd.WORK / "package").read_text() == od.work_key(rebuild=True)
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.write_text("{}")                                            # same version: kept on restart
    with pytest.raises(KeyboardInterrupt):
        od.run_all(files, lambda s, b: None, until=DAYS[2])
    assert seen == [False, True]


def _old_days(world, monkeypatch, tmp_path, name):
    import importlib.util
    monkeypatch.setenv("FEATURES_DIR", str(tmp_path))
    monkeypatch.setenv("COLLECTOR_DIR", str(world.collector))
    monkeypatch.syspath_prepend(str(world.features))
    monkeypatch.delitem(sys.modules, "features_daily", raising=False)
    spec = importlib.util.spec_from_file_location(name, world.features / "old_days.py")
    od = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(od)
    monkeypatch.setattr(od, "wait_turn", lambda: None)
    return od


def test_a_failed_series_stops_the_rebuild_before_the_next_day(world, monkeypatch, tmp_path):
    """The next day carries on from the failed one: built without it, its good files could
    be withdrawn. Stop, keep the day's work, and build the same day again on the retry."""
    import pytest
    od = _old_days(world, monkeypatch, tmp_path, "old_days_stop")
    built, cleaned, sent = [], [], []

    def build_day(day, **k):
        built.append(day)
        return [{"series": SERIES[0], "status": "error", "published": False, "detail": "killed (out of memory?)"}]
    monkeypatch.setattr(od.fd, "build_day", build_day)
    monkeypatch.setattr(od.fd, "cleanup", lambda day: cleaned.append(day))
    files = {d: {sid: {"depth": 1, "trades": 1} for sid in SERIES} for d in DAYS[:2]}
    with pytest.raises(RuntimeError, match="not rebuilt"):
        od.run_all(files, lambda s, b: sent.append(s + b), until=DAYS[2])
    assert built == [DAYS[0]] and cleaned == []
    assert "ALL DONE" not in "".join(sent) and "NOT REBUILT" in "".join(sent)


def test_a_series_that_fails_to_build_keeps_the_day_before_for_the_retry(world, monkeypatch, tmp_path):
    import crypto_lob_stream.export as ex
    import crypto_lob_stream.features as feats
    od = _old_days(world, monkeypatch, tmp_path, "old_days_keep")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    before, dirs = fd.paths(sid, DAYS[0]), fd.raw_dirs(sid)
    for p in (before["book_state"], before["extra_state"]):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x")
    (dirs["trades"] / str(DAYS[0])).mkdir(parents=True)
    (dirs["orderbook"] / str(DAYS[0])).mkdir(parents=True)
    (dirs["orderbook"] / str(DAYS[0]) / "23.parquet").write_bytes(b"x")
    monkeypatch.setattr(ex, "export_series", lambda *a, **k: {})
    monkeypatch.setattr(feats, "_run_series", lambda jobs: [{"status": "error", "detail": "boom", "seconds": 1}])
    row = fd.build_one(sid, day)
    assert row["status"] == "error"
    assert (dirs["trades"] / str(DAYS[0])).is_dir() and fd.chained(sid, day)      # the retry can carry on


def test_the_old_days_job_does_not_continue_across_a_package_change(world, monkeypatch, tmp_path):
    import pytest
    od = _old_days(world, monkeypatch, tmp_path, "old_days_old")
    (od.fd.WORK / "quality").mkdir(parents=True, exist_ok=True)
    (od.fd.WORK / "quality" / f"{DAYS[0]}.partial.json").write_text("{}")      # a day stopped part way
    (od.fd.WORK / "package").write_text("0.0.1 old")
    monkeypatch.setattr(od.fd, "build_day", lambda day, **k: pytest.fail("built across a package change"))
    files = {DAYS[0]: {sid: {"depth": 1, "trades": 1} for sid in SERIES}}
    with pytest.raises(RuntimeError, match="--rebuild"):
        od.run_all(files, lambda s, b: None)


def test_restarting_a_rebuild_with_other_dates_keeps_the_book_of_the_day_before(world, monkeypatch, tmp_path):
    """--since always starts a stretch, so work under the same package is good whatever the
    dates: clearing it would leave the stopped day with no book, and good files withdrawn."""
    import pytest
    od = _old_days(world, monkeypatch, tmp_path, "old_days_dates")
    book = od.fd.paths(SERIES[0], DAYS[0])["book_state"]                # the stopped day's day before
    book.parent.mkdir(parents=True)
    book.write_bytes(b"book")
    (od.fd.WORK / "package").write_text(od.work_key(rebuild=True))      # same package, stopped part way
    seen = []

    def build_day(day, **k):
        seen.append(book.exists())
        raise KeyboardInterrupt
    monkeypatch.setattr(od.fd, "build_day", build_day)
    files = {DAYS[0]: {sid: {"depth": 1, "trades": 1} for sid in SERIES}}
    for until, since in ((DAYS[2], DAYS[0]), (date(2026, 12, 24), None)):    # an added --since, a later --until
        with pytest.raises(KeyboardInterrupt):
            od.run_all(files, lambda s, b: None, until=until, since=since)
    assert seen == [True, True]


def test_compare_refuses_a_day_the_published_build_carried_on_into(world):
    """15 Dec was rebuilt carrying on from 14 Dec; built alone it would look emptied."""
    r = world.run("old_days.py", "--compare", str(DAYS[1]), "--series", SERIES[0])
    assert r.returncode != 0 and "day before" in r.stdout, r.stdout + r.stderr
    assert "emptied" not in r.stdout


def test_compare_takes_a_series_written_the_exchanges_way_and_a_short_published_file(world):
    f = world.file("kraken.BTCUSD", DAYS[2])
    keep = f.read_bytes()
    try:
        pl.read_parquet(f).head(5).write_parquet(f)                    # a damaged published file
        r = world.run("old_days.py", "--compare", str(DAYS[2]), "--series", "kraken.BTC/USD")
    finally:
        f.write_bytes(keep)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "kraken.BTCUSD" in r.stdout and "5 minutes" in r.stdout and "Panic" not in r.stdout + r.stderr


def test_compare_says_a_network_error_is_a_failure_not_nothing_published(world, monkeypatch, tmp_path):
    import types
    od = _old_days(world, monkeypatch, tmp_path, "old_days_net")

    def down(*a, **k):
        raise ConnectionError("no network")
    # a Hugging Face whose every download fails, whatever is installed here
    monkeypatch.setitem(sys.modules, "huggingface_hub", types.SimpleNamespace(hf_hub_download=down))
    monkeypatch.setattr(od.time, "sleep", lambda s: None)
    assert od.compare({}, DAYS[2], [SERIES[0]]) == 1


def test_a_rebuild_stopped_part_way_and_restarted_with_since_carries_the_day_on(world):
    """End to end: stop a rebuild hard inside 15 Dec, start it again with an added --since,
    and every 15 Dec series must still carry on from 14 Dec, and stay published."""
    st = world.features / "rebuild" / "state.json"
    record = json.loads(st.read_text())
    record["done"] = {}                                                 # both days to do again
    st.write_text(json.dumps(record))
    p = world.start("old_days.py", "--rebuild", "--until", str(DAYS[2]))
    oks = 0
    for line in p.stdout:
        if " ok " in line:
            oks += 1
            if oks == len(SERIES) + 1:                                  # 14 Dec done, one 15 Dec series built
                os.killpg(p.pid, signal.SIGKILL)
                break
    p.wait()
    done = json.loads(st.read_text())["done"]
    assert list(done) == [str(DAYS[0])], done                          # stopped inside 15 Dec
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]), "--since", str(DAYS[0]))
    assert r.returncode == 0, r.stdout + r.stderr
    q = pl.read_csv(world.published / "quality" / f"{DAYS[1]}.csv", infer_schema=False)
    rows = {x["series"]: x for x in q.to_dicts()}
    assert set(rows) == set(SERIES)
    assert all(rows[s]["from_previous_day"] == "True" for s in SERIES), (
        {s: rows[s]["from_previous_day"] for s in SERIES}, r.stdout[-3000:])  # the book was carried on
    assert all(world.file(s, DAYS[1]).exists() for s in SERIES)                # nothing withdrawn
    assert "WITHDRAWN" not in r.stdout


def _built(fd, sid, day):
    """A series built for the day, with its own record, as build_one leaves it."""
    for p in fd.paths(sid, day).values():
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x")
    fd.built_mark(sid, day).write_text(json.dumps({"series": sid, "day": str(day), "status": "ok", "published": True}))


def test_a_series_killed_before_it_reported_back_keeps_its_files(world, monkeypatch, tmp_path):
    """Built and recorded, then killed before result.json: its files and record are what a
    restart needs, so they are kept and used, not deleted."""
    import subprocess as sp
    od = _old_days(world, monkeypatch, tmp_path, "old_days_report")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]

    def killed_after_building(*a, **k):
        _built(fd, sid, day)
        return sp.CompletedProcess(a[0], -9, "", "")
    monkeypatch.setattr(fd.subprocess, "run", killed_after_building)
    row = fd.run_series(sid, day)
    assert row["status"] == "ok" and all(p.exists() for p in fd.paths(sid, day).values())


def test_an_earlier_failure_does_not_hide_a_later_build(world, monkeypatch, tmp_path):
    import pytest
    od = _old_days(world, monkeypatch, tmp_path, "old_days_later")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    partial = fd.WORK / "quality" / f"{day}.partial.json"
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.write_text(json.dumps({sid: {"series": sid, "status": "error", "published": False}}))
    _built(fd, sid, day)                                                 # a later attempt that finished
    monkeypatch.setattr(fd, "run_series", lambda *a: pytest.fail("built again without the day before"))
    monkeypatch.setattr(fd.csv, "DictWriter", lambda *a, **k: type("W", (), {"writeheader": lambda s: 0,
                                                                         "writerows": lambda s, r: 0})())
    rows = fd.build_day(day, series=[sid])
    assert rows[0]["status"] == "ok"


# ── Gemini's second review (FINDINGS on ad075f1) ────────────────────────────

def test_extending_a_finished_rebuild_to_a_later_day_keeps_the_chain(world):
    """1(a): a finished rebuild drops its work; a later --until must not then build the next day
    of the same stretch without the day before's book."""
    st = world.features / "rebuild" / "state.json"
    record = json.loads(st.read_text())
    record["done"] = {}
    st.write_text(json.dumps(record))
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]))          # 14 and 15 Dec, then work dropped
    assert r.returncode == 0, r.stdout + r.stderr
    later = DAYS[2] + (DAYS[1] - DAYS[0])
    r = world.run("old_days.py", "--rebuild", "--until", str(later))           # now 16 Dec too
    assert r.returncode == 0, r.stdout + r.stderr
    assert "WITHDRAWN" not in r.stdout
    q = pl.read_csv(world.published / "quality" / f"{DAYS[2]}.csv", infer_schema=False)
    assert {x["series"]: x["from_previous_day"] for x in q.to_dicts()} == {s: "True" for s in SERIES}
    assert all(world.file(s, DAYS[2]).exists() for s in SERIES)


def test_a_stretch_that_cannot_carry_on_is_rebuilt_from_its_first_day(world, monkeypatch, tmp_path):
    """1(b) and 1(a) at the level of the plan: the first day not done must carry on from the
    day before; when it can't, the whole stretch is built again from its start."""
    import pytest
    od = _old_days(world, monkeypatch, tmp_path, "old_days_rewind")
    fd = od.fd
    days = DAYS[:3]
    files = {d: {sid: {"depth": 1, "trades": 1} for sid in SERIES} for d in days}
    st = {"done": {str(d): {"package": od.package_version()} for d in days[:2]}}
    monkeypatch.setattr(fd, "load_state", lambda: st)
    built = []

    def build_day(day, **k):
        built.append(day)
        raise KeyboardInterrupt
    monkeypatch.setattr(fd, "build_day", build_day)
    with pytest.raises(KeyboardInterrupt):
        od.run_all(files, lambda s, b: None, until=days[2] + (days[1] - days[0]))
    assert built == [days[0]]                                           # nothing to carry on from: from the start
    for sid in SERIES:                                                  # now the day before is all there
        p = fd.paths(sid, days[1])
        for x in (p["book_state"], p["extra_state"]):
            x.parent.mkdir(parents=True, exist_ok=True)
            x.write_bytes(b"x")
        (fd.raw_dirs(sid)["trades"] / str(days[1])).mkdir(parents=True, exist_ok=True)
    built.clear()
    with pytest.raises(KeyboardInterrupt):
        od.run_all(files, lambda s, b: None, until=days[2] + (days[1] - days[0]))
    assert built == [days[2]]


def test_a_since_inside_a_stretch_tells_the_phone_and_is_not_retried(world):
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]), "--since", str(DAYS[1]))
    assert r.returncode == 2, r.stdout + r.stderr                       # the unit doesn't restart on 2
    assert "PHONE: PROBLEM" in r.stdout and str(DAYS[0]) in r.stdout


def test_compare_takes_okx_spot_in_the_exchanges_spelling(world, monkeypatch, tmp_path, capsys):
    od = _old_days(world, monkeypatch, tmp_path, "old_days_okx")
    assert od.series_id("okx.BTC-USDT") == "okx.BTCUSDT" and od.series_id("kraken.BTC/USD") == "kraken.BTCUSD"
    monkeypatch.setattr(od, "_built_afresh", lambda day, into: {"okx.BTCUSDT": False})
    od.compare({}, DAYS[2], ["okx.BTC-USDT"])
    out = capsys.readouterr().out
    assert "okx.BTCUSDT" in out and "nothing published" not in out


def test_a_manual_build_of_a_recent_day_builds_it_and_leaves_no_partial(world, monkeypatch, tmp_path):
    od = _old_days(world, monkeypatch, tmp_path, "old_days_manual")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    _built(fd, sid, day)
    ran = []
    monkeypatch.setattr(fd, "run_series", lambda s, d: ran.append(s) or {"series": s, "status": "ok", "published": True})
    fd.build_day(day, only=[sid])
    assert ran == [sid] and not (fd.WORK / "quality" / f"{day}.partial.json").exists()
    fd.cleanup(day)
    assert not fd.built_mark(sid, day).exists()                         # the record goes with the day


# ── CodeRabbit on 4715a74 ───────────────────────────────────────────────────

def test_an_earlier_record_is_not_taken_for_a_new_build_that_stopped(world, monkeypatch, tmp_path):
    import subprocess as sp
    od = _old_days(world, monkeypatch, tmp_path, "old_days_stale_mark")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    _built(fd, sid, day)                                                 # an earlier build and its record

    def replaced_then_killed(*a, **k):                                   # new files written, no record yet
        fd.paths(sid, day)["features"].write_bytes(b"new")
        return sp.CompletedProcess(a[0], -9, "", "")
    monkeypatch.setattr(fd.subprocess, "run", replaced_then_killed)
    row = fd.run_series(sid, day)
    assert row["status"] == "error" and not fd.built_mark(sid, day).exists()


def test_a_later_build_by_hand_replaces_the_saved_row(world, monkeypatch, tmp_path):
    """A --no-upload build since withheld the series: its own record, not the saved row, counts."""
    import pytest
    od = _old_days(world, monkeypatch, tmp_path, "old_days_hand")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    partial = fd.WORK / "quality" / f"{day}.partial.json"
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.write_text(json.dumps({sid: {"series": sid, "status": "ok", "published": True}}))
    _built(fd, sid, day)
    fd.built_mark(sid, day).write_text(json.dumps({"series": sid, "status": "ok", "published": False,
                                                    "detail": "withheld: no valid order book"}))
    monkeypatch.setattr(fd, "run_series", lambda *a: pytest.fail("built again"))
    monkeypatch.setattr(fd.csv, "DictWriter", lambda *a, **k: type("W", (), {"writeheader": lambda s: 0,
                                                                         "writerows": lambda s, r: 0})())
    assert fd.build_day(day, series=[sid])[0]["published"] is False


def test_the_plan_shows_what_a_rebuild_would_build_and_changes_nothing(world, monkeypatch, tmp_path):
    od = _old_days(world, monkeypatch, tmp_path, "old_days_plan")
    days = DAYS[:3]
    files = {d: {sid: {"depth": 1, "trades": 1} for sid in SERIES} for d in days}
    st = {"done": {str(d): {"package": od.package_version()} for d in days[:2]}}
    keep = od.fd.WORK / "quality" / f"{days[0]}.partial.json"
    keep.parent.mkdir(parents=True, exist_ok=True)
    keep.write_text("{}")
    assert od.rebuild_days(files, st, days[2] + (days[1] - days[0]), None) == days   # rewound, as a run would
    assert keep.exists()                                                # and nothing deleted


def test_an_older_stretch_is_checked_again_when_it_is_reached(world, monkeypatch, tmp_path):
    """A newer stretch built first can replace the raw hours an older one's resumed day needs:
    that stretch is then built from its start, not resumed."""
    import pytest
    from datetime import timedelta
    od = _old_days(world, monkeypatch, tmp_path, "old_days_recheck")
    fd = od.fd
    old = [DAYS[0] - timedelta(days=10 - i) for i in range(3)]          # 4, 5, 6 Dec: two done
    new = [DAYS[0]]                                                     # 14 Dec, not done
    files = {d: {sid: {"depth": 1, "trades": 1} for sid in SERIES} for d in old + new}
    st = {"done": {str(d): {"package": od.package_version()} for d in old[:2]}}
    monkeypatch.setattr(fd, "load_state", lambda: st)
    fd.WORK.mkdir(parents=True, exist_ok=True)
    (fd.WORK / "package").write_text(od.work_key(rebuild=True))        # this package's work: kept
    for sid in SERIES:                                                  # old[1]'s carry-over is there at first
        p = fd.paths(sid, old[1])
        for x in (p["book_state"], p["extra_state"]):
            x.parent.mkdir(parents=True, exist_ok=True)
            x.write_bytes(b"x")
        (fd.raw_dirs(sid)["trades"] / str(old[1])).mkdir(parents=True, exist_ok=True)
    built = []

    def build_day(day, **k):
        built.append(day)
        if day == new[0]:                                               # as a stretch start does: raw dirs replaced
            for sid in SERIES:
                shutil.rmtree(fd.raw_dirs(sid)["trades"], ignore_errors=True)
            return [{"series": s, "status": "ok", "published": True} for s in SERIES]
        raise KeyboardInterrupt
    monkeypatch.setattr(fd, "build_day", build_day)
    for name in ("stage", "save_state", "cleanup"):
        monkeypatch.setattr(fd, name, lambda *a, **k: [])
    monkeypatch.setattr(fd, "upload", lambda *a: 0)
    monkeypatch.setattr(od, "withdraw_stale", lambda *a: [])
    with pytest.raises(KeyboardInterrupt):
        od.run_all(files, lambda s, b: None, until=DAYS[1])
    assert built == [new[0], old[0]]                                    # not old[2]: it can't carry on now


def test_a_saved_row_is_not_trusted_once_a_later_build_stopped_half_way(world, monkeypatch, tmp_path):
    """A full day left an ok row and its record. A build by hand then removed the record (as it
    does first), replaced the files, and both it and the job above it were killed, so nothing
    tidied up after it. The saved row no longer describes those files."""
    od = _old_days(world, monkeypatch, tmp_path, "old_days_both")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    partial = fd.WORK / "quality" / f"{day}.partial.json"
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.write_text(json.dumps({sid: {"series": sid, "status": "ok", "published": True}}))
    _built(fd, sid, day)                                                 # the full day's build and record
    fd.built_mark(sid, day).unlink()                                     # the build by hand, as it starts
    fd.paths(sid, day)["features"].write_bytes(b"half")                  # ...writes, and is killed with its job
    ran = []
    monkeypatch.setattr(fd, "run_series", lambda s, d: ran.append(s) or {"series": s, "status": "ok", "published": True})
    monkeypatch.setattr(fd.csv, "DictWriter", lambda *a, **k: type("W", (), {"writeheader": lambda s: 0,
                                                                         "writerows": lambda s, r: 0})())
    rows = fd.build_day(day, series=[sid])
    assert ran == [sid] and rows[0]["status"] == "ok"                     # built again, not the old row


def test_a_build_killed_while_its_job_lives_is_tidied_away(world, monkeypatch, tmp_path):
    """The other half: if only the build is killed, the job above it removes its half-written
    files, so nothing half-built is ever taken for built."""
    import subprocess as sp
    od = _old_days(world, monkeypatch, tmp_path, "old_days_tidy")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    _built(fd, sid, day)

    def replaced_then_killed(*a, **k):
        fd.paths(sid, day)["features"].write_bytes(b"half")
        return sp.CompletedProcess(a[0], -9, "", "")
    monkeypatch.setattr(fd.subprocess, "run", replaced_then_killed)
    assert fd.run_series(sid, day)["status"] == "error"
    assert not any(p.exists() for p in fd.paths(sid, day).values()) and not fd.built_mark(sid, day).exists()


def test_a_series_with_files_but_no_record_is_built_again(world, monkeypatch, tmp_path):
    od = _old_days(world, monkeypatch, tmp_path, "old_days_norecord")
    fd, sid, day = od.fd, SERIES[0], DAYS[1]
    partial = fd.WORK / "quality" / f"{day}.partial.json"
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.write_text(json.dumps({sid: {"series": sid, "status": "ok", "published": True}}))
    for p in fd.paths(sid, day).values():
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x")
    ran = []
    monkeypatch.setattr(fd, "run_series", lambda s, d: ran.append(s) or {"series": s, "status": "ok", "published": True})
    monkeypatch.setattr(fd.csv, "DictWriter", lambda *a, **k: type("W", (), {"writeheader": lambda s: 0,
                                                                         "writerows": lambda s, r: 0})())
    fd.build_day(day, series=[sid])
    assert ran == [sid]


def _verify(world):
    return world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]), "--verify")


def test_verify_passes_a_finished_rebuild_and_finds_what_is_wrong(world):
    """The last box of a rebuild: every day as published, checked from the hub (reads only)."""
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]))   # finished, whatever ran before
    assert r.returncode == 0, r.stdout + r.stderr
    before = digest(world.published)
    r = _verify(world)
    assert r.returncode == 0 and "2 days checked: every day as it should be" in r.stdout, r.stdout + r.stderr
    assert f"{DAYS[0]}: 3 of 3 series published" in r.stdout
    assert digest(world.published) == before                       # reads only

    short, gone = world.file("kraken.BTCUSD", DAYS[1]), world.file("binance.BTCUSDT", DAYS[0])
    keep_short, keep_gone = short.read_bytes(), gone.read_bytes()
    try:
        pl.read_parquet(short).head(5).write_parquet(short)
        gone.unlink()
        r = _verify(world)
    finally:
        short.write_bytes(keep_short)
        gone.write_bytes(keep_gone)
    assert r.returncode == 1, r.stdout + r.stderr
    assert "PROBLEM kraken.BTCUSD: 5 rows, not 1440" in r.stdout
    assert "PROBLEM binance.BTCUSDT: passed but its file is missing" in r.stdout
    assert f"{DAYS[0]}: 2 of 3 series published" in r.stdout              # the missing one isn't counted
    assert f"PROBLEMS on 2 ({DAYS[0]}, {DAYS[1]})" in r.stdout


def test_verify_finds_a_withheld_series_still_published_and_a_crossed_book(world):
    q = world.published / "quality" / f"{DAYS[0]}.parquet"
    keep = q.read_bytes()
    try:
        d = pl.read_parquet(q)
        d = d.with_columns(
            pl.when(pl.col("series") == "binance.BTCUSDT").then(False).otherwise(pl.col("published")).alias("published"),
            pl.when(pl.col("series") == "binance.BTCUSDT").then(pl.lit("no valid order book"))
              .otherwise(pl.col("detail")).alias("detail"),
            pl.when(pl.col("series") == "kraken.BTCUSD").then(0.2).otherwise(pl.col("book_crossed")).alias("book_crossed"))
        d.write_parquet(q)
        r = _verify(world)
    finally:
        q.write_bytes(keep)
    assert r.returncode == 1, r.stdout + r.stderr
    assert "withheld (no valid order book) but its file is still published" in r.stdout
    assert "PROBLEM kraken.BTCUSD: book crossed 20.0% of the time" in r.stdout
    assert f"{DAYS[0]}: 2 of 3 series published, withheld: binance.BTCUSDT" in r.stdout


def test_verify_says_a_day_not_rebuilt_by_this_package(world):
    state = world.features / "rebuild" / "state.json"
    keep = state.read_text()
    try:
        st = json.loads(keep)
        st["done"][str(DAYS[1])]["package"] = "0.0.1"
        state.write_text(json.dumps(st))
        r = _verify(world)
    finally:
        state.write_text(keep)
    assert r.returncode == 1 and f"{DAYS[1]}: 3 of 3 series published\n    PROBLEM not built by crypto-lob-stream" in r.stdout, r.stdout


def test_verify_finds_a_file_published_for_a_series_not_in_the_day(world):
    """Starting from what is on the hub, not only from what is expected: an older build's file for a
    series the day no longer has (as in the rebuild test) is a problem too."""
    stale = world.published / "spot" / "binance" / "ETHUSDT" / f"{DAYS[0]}.parquet"
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_bytes(world.file("binance.BTCUSDT", DAYS[0]).read_bytes())
    try:
        r = _verify(world)
    finally:
        stale.unlink()
    assert r.returncode == 1, r.stdout + r.stderr
    assert f"PROBLEM spot/binance/ETHUSDT/{DAYS[0]}.parquet: published, but not in the quality file" in r.stdout


def test_verify_rejects_an_empty_quality_file(world):
    q = world.published / "quality" / f"{DAYS[1]}.parquet"
    keep = q.read_bytes()
    try:
        pl.read_parquet(q).head(0).write_parquet(q)
        r = _verify(world)
    finally:
        q.write_bytes(keep)
    assert r.returncode == 1, r.stdout + r.stderr
    assert "PROBLEM kraken.BTCUSD: not in the quality file" in r.stdout
    assert f"{DAYS[1]}: 0 of 3 series published" in r.stdout


def test_verify_finds_a_passing_series_the_raw_data_does_not_have(world):
    """A file and a passing quality row for a series not in the day's raw data: the two disagree."""
    q, f = world.published / "quality" / f"{DAYS[0]}.parquet", world.file("binance.BTCUSDT", DAYS[0])
    extra = world.published / "spot" / "binance" / "ETHUSDT" / f"{DAYS[0]}.parquet"
    keep = q.read_bytes()
    try:
        d = pl.read_parquet(q)
        d = pl.concat([d, d.filter(pl.col("series") == "binance.BTCUSDT").with_columns(series=pl.lit("binance.ETHUSDT"))])
        d.write_parquet(q)
        extra.parent.mkdir(parents=True, exist_ok=True)
        extra.write_bytes(f.read_bytes())                                     # 1,440 rows, passed
        r = _verify(world)
    finally:
        q.write_bytes(keep)
        extra.unlink()
    assert r.returncode == 1, r.stdout + r.stderr
    assert "PROBLEM binance.ETHUSDT: published and passed, but the raw data has no such series that day" in r.stdout
