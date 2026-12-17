"""The job for the days before the nightly one, from the raw files on (a fake) Hugging Face.
Runs after test_1, whose files it is compared with."""
import json
import os
import signal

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
