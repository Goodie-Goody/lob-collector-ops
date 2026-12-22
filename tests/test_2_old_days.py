"""The job for the days before the nightly one, from the raw files on (a fake) Hugging Face.
Runs after test_1, whose files it is compared with."""
import json
import os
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


def test_rebuild_can_start_from_a_day(world):
    r = world.run("old_days.py", "--rebuild", "--until", str(DAYS[2]), "--since", str(DAYS[1]), "--plan")
    assert r.returncode == 0 and str(DAYS[0]) not in r.stdout and str(DAYS[1]) in r.stdout, r.stdout + r.stderr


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
    assert (od.fd.WORK / "package").read_text() == od.package_version()
    partial.parent.mkdir(parents=True, exist_ok=True)
    partial.write_text("{}")                                            # same version: kept on restart
    with pytest.raises(KeyboardInterrupt):
        od.run_all(files, lambda s, b: None, until=DAYS[2])
    assert seen == [False, True]
