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
