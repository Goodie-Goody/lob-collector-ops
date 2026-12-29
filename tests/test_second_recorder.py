"""The second recorder (oracle_setup.sh --second): records only, keeps no token, reboots on
another day, deletes its oldest days by space; and the raw-size measurement."""
import json
import os
import re
import subprocess
import sys
from datetime import date

import pytest
from conftest import OPS

sys.path.insert(0, str(OPS / "tools"))
import prune_by_space as pb      # collector/ is on the path (conftest)

SETUP = OPS / "oracle_setup.sh"
TODAY = date(2026, 12, 29)


def _day(data, day, mb, table="depth", name="000000"):
    p = data / table / "binance" / "BTCUSDT" / f"{day}-{name}.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"x" * int(mb * 1e6))
    return p


# ── prune_by_space ───────────────────────────────────────────────────────────────

def test_the_oldest_days_go_first_until_the_files_fit(tmp_path):
    for d in (24, 25, 26, 27, 28, 29):
        _day(tmp_path, f"2026-12-{d}", 1)
    gone, total = pb.prune(tmp_path, int(3.5e6), TODAY)
    assert [g[0].day for g in gone] == [24, 25, 26]                     # three oldest, in order
    assert int(total) == 3_000_000
    left = sorted(p.name[:10] for p in tmp_path.rglob("*.parquet"))
    assert left == ["2026-12-27", "2026-12-28", "2026-12-29"]


def test_today_and_yesterday_are_kept_even_over_the_limit(tmp_path):
    """Yesterday's last minutes are in files named after today: neither day is deleted."""
    for d in (27, 28, 29):
        _day(tmp_path, f"2026-12-{d}", 2)
    gone, _ = pb.prune(tmp_path, 1, TODAY)
    assert [g[0].day for g in gone] == [27]
    assert sorted(p.name[:10] for p in tmp_path.rglob("*.parquet")) == ["2026-12-28", "2026-12-29"]


def test_a_whole_day_goes_across_every_table_and_series(tmp_path):
    _day(tmp_path, "2026-12-20", 1, table="depth")
    _day(tmp_path, "2026-12-20", 1, table="trades", name="120000")
    _day(tmp_path, "2026-12-28", 1)
    gone, _ = pb.prune(tmp_path, int(1.5e6), TODAY)
    assert gone == [(date(2026, 12, 20), 2, 2_000_000)]
    assert not (tmp_path / "trades").exists()                           # emptied folders go too
    assert (tmp_path / "depth" / "binance" / "BTCUSDT").is_dir()


def test_files_that_are_not_the_recorders_are_left_alone(tmp_path):
    keep = tmp_path / "depth" / "binance" / "BTCUSDT" / "notes.parquet"
    keep.parent.mkdir(parents=True)
    keep.write_bytes(b"x" * 5_000_000)
    _day(tmp_path, "2026-12-20", 1)
    pb.prune(tmp_path, 1, TODAY)
    assert keep.exists()                                                # not counted, not deleted


def test_a_dry_run_deletes_nothing(tmp_path):
    for d in (20, 28):
        _day(tmp_path, f"2026-12-{d}", 1)
    gone, _ = pb.prune(tmp_path, 1, TODAY, dry_run=True)
    assert [g[0].day for g in gone] == [20]
    assert len(list(tmp_path.rglob("*.parquet"))) == 2


@pytest.mark.parametrize("text,ok", [("40", True), ("0", False), ("-5", False), ("lots", False)])
def test_the_limit_must_be_a_positive_number(tmp_path, monkeypatch, text, ok):
    f = tmp_path / "prune_gb"
    f.write_text(text)
    monkeypatch.setattr(pb, "LIMIT_FILE", f)
    if ok:
        assert pb.limit_bytes() == 40_000_000_000
    else:
        with pytest.raises((SystemExit, ValueError)):
            pb.limit_bytes()


def test_without_a_limit_file_the_default_is_used(tmp_path, monkeypatch):
    monkeypatch.setattr(pb, "LIMIT_FILE", tmp_path / "missing")
    assert pb.limit_bytes() == pb.DEFAULT_GB * 1_000_000_000


# ── oracle_setup.sh, the role checks (they stop before anything is installed) ────

def _setup(home, *args):
    text = SETUP.read_text()
    # never run a version that can't be pointed at a test folder: it would install for real
    assert "${LOB_HOME:-/home/ubuntu}" in text, "oracle_setup.sh can't be run in a test folder"
    # and if a check ever stops working, the first thing the script runs is sudo: a fake one
    # that refuses and says so, so the test fails instead of installing on the machine
    fake = home / "fakebin"
    fake.mkdir(exist_ok=True)
    for cmd in ("sudo", "timedatectl", "apt-get", "systemctl"):
        (fake / cmd).write_text("#!/bin/sh\necho \"SETUP WENT PAST ITS CHECKS: $0 $*\"\nexit 99\n")
        (fake / cmd).chmod(0o755)
    r = subprocess.run(["bash", str(SETUP), *args], capture_output=True, text=True, timeout=30,
                       env={**os.environ, "LOB_HOME": str(home), "PATH": f"{fake}:{os.environ['PATH']}"},
                       stdin=subprocess.DEVNULL)
    assert "SETUP WENT PAST ITS CHECKS" not in r.stdout + r.stderr, r.stdout + r.stderr
    return r


def test_a_second_recorder_refuses_to_set_up_with_a_hugging_face_token(tmp_path):
    (tmp_path / "collector").mkdir()
    (tmp_path / "collector" / "hf_token").write_text("not a real token")
    r = _setup(tmp_path, "--second")
    assert r.returncode == 1 and "holds no Hugging Face token" in r.stdout, r.stdout + r.stderr


def test_the_role_is_remembered_so_a_plain_re_run_stays_a_second_recorder(tmp_path):
    (tmp_path / "collector").mkdir()
    (tmp_path / "collector" / "role").write_text("second\n")
    (tmp_path / "collector" / "hf_token").write_text("not a real token")
    r = _setup(tmp_path)                          # no --second: the role file decides
    assert r.returncode == 1 and "holds no Hugging Face token" in r.stdout, r.stdout + r.stderr


@pytest.mark.parametrize("args,role", [(["--first"], None), ([], "backup")])
def test_an_unknown_option_or_role_stops_the_setup(tmp_path, args, role):
    (tmp_path / "collector").mkdir()
    if role:
        (tmp_path / "collector" / "role").write_text(role)
    r = _setup(tmp_path, *args)
    assert r.returncode == 2, r.stdout + r.stderr


def test_the_features_job_refuses_to_set_up_on_a_second_recorder(tmp_path):
    (tmp_path / "collector").mkdir()
    (tmp_path / "collector" / "role").write_text("second\n")
    fake = tmp_path / "fakebin"
    fake.mkdir()
    for cmd in ("sudo", "systemctl", "python3"):
        (fake / cmd).write_text("#!/bin/sh\necho \"SETUP WENT PAST ITS CHECKS: $0 $*\"\nexit 99\n")
        (fake / cmd).chmod(0o755)
    r = subprocess.run(["bash", str(OPS / "features" / "setup.sh"), "--on"], capture_output=True, text=True,
                       timeout=30, env={**os.environ, "HOME": str(tmp_path), "PATH": f"{fake}:{os.environ['PATH']}"},
                       stdin=subprocess.DEVNULL)
    assert "SETUP WENT PAST ITS CHECKS" not in r.stdout + r.stderr, r.stdout + r.stderr
    assert r.returncode == 1 and "this is a second recorder" in r.stdout, r.stdout + r.stderr


def test_only_the_main_recorder_gets_an_upload_job_and_only_the_second_one_prunes():
    s = SETUP.read_text()
    main_from = s.index('if [ "$ROLE" = main ]; then\nsudo tee /etc/systemd/system/lob-upload.service')
    other = s.index("\nelse\n", main_from)
    end = s.index("\nfi\n", other)
    assert s.index("lob-upload.timer >/dev/null <<UNIT") < other           # upload units: main only
    assert other < s.index("lob-prune.service >/dev/null <<UNIT") < end    # prune units: second only
    assert s.count("lob-upload.service >/dev/null <<UNIT") == 1
    assert "prune_by_space.py" in s[s.index("== 4/6"):s.index("== 5/6")]   # copied to the server


def test_the_two_recorders_check_for_a_reboot_on_different_days():
    s = SETUP.read_text()
    days = dict(re.findall(r"^\s*(main|second)\) REBOOT_DAY=(\w+) ;;", s, re.M))
    assert days == {"main": "Sun", "second": "Wed"}
    assert "OnCalendar=$REBOOT_DAY *-*-* 05:07:00 UTC" in s


# ── measure_raw.py ───────────────────────────────────────────────────────────────

def test_the_measurement_reports_each_table_and_the_raw_size_per_day(tmp_path):
    import measure_raw as mr
    for table, mb in (("raw", 30), ("depth", 8), ("trades", 2)):
        p = tmp_path / table / "bybit" / "ALL" / "2026-12-29-120000.parquet"
        p.parent.mkdir(parents=True)
        p.write_bytes(b"x" * mb * 1_000_000)
    found = mr.sizes(tmp_path)
    assert found == {"raw": 30_000_000, "depth": 8_000_000, "trades": 2_000_000}
    lines = mr.report(found, 3600)
    assert lines[0].startswith("raw") and "0.72 GB a day" in lines[0]     # 30 MB an hour x 24
    assert lines[-1] == "raw is 3.0 times the parsed tables"


@pytest.mark.parametrize("problem", ["unknown group", "folder exists", "too short"])
def test_the_measurement_refuses_before_connecting_to_anything(tmp_path, problem):
    series = tmp_path / "series.json"
    series.write_text(json.dumps({"groups": {"bybit_b": []}}))
    out = tmp_path / "out"
    args = ["bybit_b", str(out), "--seconds", "3600"]
    if problem == "unknown group":
        args[0] = "nope"
    elif problem == "folder exists":
        out.mkdir()
    else:
        args[-1] = "60"
    r = subprocess.run([sys.executable, str(OPS / "tools" / "measure_raw.py"), *args, "--series", str(series)],
                       capture_output=True, text=True, timeout=30)
    assert r.returncode != 0 and r.stderr.strip(), r.stdout + r.stderr
    assert not (out / "logs").exists()                                    # nothing recorded


def test_the_measurement_reports_peak_memory_and_it_counts_what_was_used():
    """keep_raw holds messages in memory until each flush: the tool reports the peak."""
    import measure_raw as mr
    before = mr.peak_mb()
    block = bytearray(200 * 1024 * 1024)          # 200 MB, touched so it is really in memory
    for i in range(0, len(block), 4096):
        block[i] = 1
    assert mr.peak_mb() >= before and mr.peak_mb() > 200
    del block
