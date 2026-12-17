"""The nightly features job, run for real against a fake Hugging Face. In file order."""
import json
import os
import signal
import time

import polars as pl
from conftest import DAYS, SERIES, digest

DAY = DAYS[-1]


def _uploaded(w, *days):
    (w.collector / "upload_state.json").write_text(json.dumps({"uploaded": {str(d): {} for d in days}}))


def test_waits_for_the_raw_upload(world):
    _uploaded(world, DAYS[1])
    p = world.start("features_daily.py")
    time.sleep(8)
    waiting = p.poll() is None
    os.killpg(p.pid, signal.SIGKILL)
    p.wait()
    assert waiting and not (world.features / "work" / "features").exists()


def test_a_damaged_upload_is_not_marked_done(world):
    _uploaded(world, DAYS[1], DAY)
    (world.hub / "damage_upload").touch()
    r = world.run("features_daily.py")
    state = world.features / "state.json"
    assert not state.exists() or str(DAY) not in json.loads(state.read_text())["done"], r.stdout
    assert world.file(SERIES[0], DAY).exists(), "it must get as far as uploading"
    assert "PHONE: PROBLEM" in r.stdout


def test_the_next_run_repairs_it(world):
    r = world.run("features_daily.py")
    assert r.returncode == 0, r.stdout + r.stderr
    assert str(DAY) in json.loads((world.features / "state.json").read_text())["done"]
    assert "PHONE: features 2026-12-16" in r.stdout
    schema = json.loads((world.features / "schema.json").read_text())
    for sid in SERIES:
        f = pl.read_parquet(world.file(sid, DAY))
        assert f.height == 1440
        assert f.columns == [c for c, _ in schema["perpetuals" if "futures" in sid else "spot"]]
        assert f["qc_book_valid_frac"].mean() > 0.95


def test_quality_report_is_there_in_both_formats(world):
    q = pl.read_parquet(world.published / "quality" / f"{DAY}.parquet")
    c = pl.read_csv(world.published / "quality" / f"{DAY}.csv")
    assert q.columns == c.columns and sorted(q["series"]) == SERIES and q["published"].all()


def test_nothing_left_to_do_and_raw_files_untouched(world):
    r = world.run("features_daily.py")
    assert "nothing to do" in r.stdout and "PHONE" not in r.stdout
    assert digest(world.collector / "data") == world.before
