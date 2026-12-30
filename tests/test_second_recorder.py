"""The second recorder (oracle_setup.sh --second): records only, keeps no token, reboots on
another day, deletes its oldest days by space; and the raw-size measurement."""
import json
import os
import re
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest
from conftest import OPS

sys.path.insert(0, str(OPS / "tools"))
import prune_by_space as pb      # collector/ is on the path (conftest)

SETUP = OPS / "oracle_setup.sh"
TODAY = date(2026, 12, 29)


def _day(data, day, mb, table="depth", name="000000", series=("binance", "BTCUSDT")):
    p = data.joinpath(table, *series, f"{day}-{name}.parquet")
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
    _day(tmp_path, "2026-12-20", 1, table="depth", series=("bybit", "ETHUSDT"))     # another exchange and asset
    _day(tmp_path, "2026-12-28", 1)
    gone, _ = pb.prune(tmp_path, int(1.5e6), TODAY)
    assert gone == [(date(2026, 12, 20), 3, 3_000_000)]
    assert not (tmp_path / "trades").exists() and not (tmp_path / "depth" / "bybit").exists()   # emptied folders go too
    assert (tmp_path / "depth" / "binance" / "BTCUSDT").is_dir()


def test_files_that_are_not_the_recorders_are_left_alone(tmp_path):
    """5 MB of notes and a 1 MB day under a 2 MB limit: the notes don't count, so nothing is over it."""
    keep = tmp_path / "depth" / "binance" / "BTCUSDT" / "notes.parquet"
    keep.parent.mkdir(parents=True)
    keep.write_bytes(b"x" * 5_000_000)
    day = _day(tmp_path, "2026-12-20", 1)
    gone, total = pb.prune(tmp_path, 2_000_000, TODAY)
    assert gone == [] and int(total) == 1_000_000                       # not counted
    assert keep.exists() and day.exists()                               # not deleted, and nothing else either
    pb.prune(tmp_path, 1, TODAY)
    assert keep.exists() and not day.exists()                           # over the limit: only the recording goes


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

FAKE_SYSTEMCTL = """#!/bin/sh
# read-only questions answered like systemd: show -p ActiveState says active for FAKE_ACTIVE and
# activating for FAKE_ACTIVATING (a oneshot job while it runs); is-enabled says enabled for
# FAKE_ENABLED, static for FAKE_STATIC (a unit with no [Install], which exits 0 too), else disabled
for a in "$@"; do unit=$a; done          # the unit is the last word, whatever options come first
case "$1" in
  show)
    for u in $FAKE_ACTIVE; do [ "$u" = "$unit" ] && { echo active; exit 0; }; done
    for u in $FAKE_ACTIVATING; do [ "$u" = "$unit" ] && { echo activating; exit 0; }; done
    echo inactive; exit 0 ;;
  is-active)
    for u in $FAKE_ACTIVE; do [ "$u" = "$unit" ] && exit 0; done
    exit 3 ;;
  is-enabled)
    for u in $FAKE_ENABLED; do [ "$u" = "$unit" ] && { echo enabled; exit 0; }; done
    for u in $FAKE_STATIC; do [ "$u" = "$unit" ] && { echo static; exit 0; }; done
    echo disabled; exit 1 ;;
esac
echo "SETUP WENT PAST ITS CHECKS: $0 $*"
exit 99
"""


FAKE_CURL = """#!/bin/sh
# answers like an exchange: FAKE_CURL_BLOCKED urls say "restricted location" (HTTP 451),
# FAKE_CURL_DOWN urls never answer (curl writes 000), every other url says {} with HTTP 200
for a in "$@"; do url=$a; done
for u in $FAKE_CURL_BLOCKED; do [ "$u" = "$url" ] && { printf '{"msg":"Service unavailable from a restricted location"}\\n451'; exit 0; }; done
for u in $FAKE_CURL_BLOCKED_200; do [ "$u" = "$url" ] && { printf '{"msg":"Service unavailable from a restricted location"}\\n200'; exit 0; }; done
for u in $FAKE_CURL_DOWN; do [ "$u" = "$url" ] && { printf '\\n000'; exit 28; }; done
printf '{}\\n200'
"""


def _setup(home, *args, active="", activating="", enabled="", static="", past_checks=False, blocked="", down="",
           blocked_200=""):
    text = SETUP.read_text()
    # never run a version that can't be pointed at a test folder: it would install for real
    assert "${LOB_HOME:-/home/ubuntu}" in text, "oracle_setup.sh can't be run in a test folder"
    # and if a check ever stops working, the first thing the script runs is sudo: a fake one
    # that refuses and says so, so the test fails instead of installing on the machine
    fake = home / "fakebin"
    fake.mkdir(exist_ok=True)
    for cmd in ("sudo", "timedatectl", "apt-get"):
        (fake / cmd).write_text("#!/bin/sh\necho \"SETUP WENT PAST ITS CHECKS: $0 $*\"\nexit 99\n")
        (fake / cmd).chmod(0o755)
    (fake / "systemctl").write_text(FAKE_SYSTEMCTL)
    (fake / "systemctl").chmod(0o755)
    (fake / "curl").write_text(FAKE_CURL)              # never the real network
    (fake / "curl").chmod(0o755)
    r = subprocess.run(["bash", str(SETUP), *args], capture_output=True, text=True, timeout=30,
                       env={**os.environ, "LOB_HOME": str(home), "PATH": f"{fake}:{os.environ['PATH']}",
                            "FAKE_ACTIVE": active, "FAKE_ENABLED": enabled, "FAKE_STATIC": static,
                            "FAKE_CURL_BLOCKED": blocked, "FAKE_CURL_DOWN": down, "FAKE_CURL_BLOCKED_200": blocked_200,
                            "FAKE_ACTIVATING": activating},
                       stdin=subprocess.DEVNULL)
    went_past = "SETUP WENT PAST ITS CHECKS" in r.stdout + r.stderr
    assert went_past is past_checks, r.stdout + r.stderr
    return r


@pytest.mark.parametrize("token", ["hf_token", "hf_token_features"])
def test_a_second_recorder_refuses_to_set_up_with_a_hugging_face_token(tmp_path, token):
    (tmp_path / "collector").mkdir()
    (tmp_path / "collector" / token).write_text("not a real token")
    r = _setup(tmp_path, "--second")
    assert r.returncode == 1 and f"remove {tmp_path}/collector/{token} first" in r.stdout, r.stdout + r.stderr


UNITS = ["lob-upload.timer", "lob-upload.service", "lob-features.timer", "lob-features.service",
         "lob-features-old.service", "lob-features-rebuild.service"]


@pytest.mark.parametrize("state", ["active", "activating", "enabled"])
@pytest.mark.parametrize("unit", UNITS)
def test_a_second_recorder_refuses_while_an_upload_or_features_job_is_set_up(tmp_path, unit, state):
    """Such jobs don't read the role: running or enabled, they could go on publishing. Active and
    enabled are checked apart, so neither half of the guard can go unnoticed."""
    (tmp_path / "collector").mkdir()
    r = _setup(tmp_path, "--second", **{state: unit})
    assert r.returncode == 1 and f"{unit} is still set up here" in r.stdout, r.stdout + r.stderr


@pytest.mark.parametrize("unit", ["lob-upload.service", "lob-features.service"])
def test_a_static_service_that_is_not_running_does_not_stop_the_setup(tmp_path, unit):
    """A unit with no [Install] says "static" to is-enabled, for ever: once its timer is off and it isn't
    running, the setup goes on (here, past its checks to the fake sudo), or the recovery it asks for
    could never work."""
    (tmp_path / "collector").mkdir()
    _setup(tmp_path, "--second", static=unit, past_checks=True)


BINANCE = "https://api.binance.com/api/v3/ping"
KRAKEN = "https://api.kraken.com/0/public/Time"


@pytest.mark.parametrize("blocked,down,blocked_200,named", [(BINANCE, "", "", BINANCE), ("", KRAKEN, "", KRAKEN),
                                                            ("", "", BINANCE, BINANCE)],
                         ids=["a location Binance blocks", "an exchange that never answers",
                              "restricted, though HTTP 200"])
def test_a_second_recorder_refuses_when_an_exchange_cant_be_reached(tmp_path, blocked, down, blocked_200, named):
    """#47: every exchange is checked from the new server before anything is installed. The status and
    the words are each checked: one case only says "restricted", with HTTP 200."""
    (tmp_path / "collector").mkdir()
    r = _setup(tmp_path, "--second", blocked=blocked, down=down, blocked_200=blocked_200)
    assert r.returncode == 1 and "can't be reached from this server" in r.stdout and named in r.stdout, r.stdout


def test_when_every_exchange_answers_the_setup_goes_on(tmp_path):
    (tmp_path / "collector").mkdir()
    r = _setup(tmp_path, "--second", past_checks=True)
    assert "every exchange answers" in r.stdout, r.stdout


def test_the_main_role_removes_a_clean_up_left_from_a_second_recorder():
    """The clean-up deletes days without checking they are uploaded: it can't stay once uploads start."""
    s = SETUP.read_text()
    main = s[s.index('if [ "$ROLE" = main ]; then\n'):s.index("lob-upload.service >/dev/null <<UNIT")]
    assert "disable --now lob-prune.timer lob-prune.service" in main
    assert "rm -f /etc/systemd/system/lob-prune.service /etc/systemd/system/lob-prune.timer" in main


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
    main_from = s.rindex('if [ "$ROLE" = main ]; then\n', 0, s.index("lob-upload.service >/dev/null <<UNIT"))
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


@pytest.mark.parametrize("problem,says", [("unknown group", "no group 'nope'"), ("folder exists", "already exists"),
                                          ("too short", "at least 3660"), ("inside the recording", "inside the live recording"),
                                          ("the recording itself", "inside the live recording")])
def test_the_measurement_refuses_before_connecting_to_anything(tmp_path, problem, says):
    series = tmp_path / "series.json"
    series.write_text(json.dumps({"groups": {"bybit_b": []}}))
    live = tmp_path / "collector" / "data"
    live.mkdir(parents=True)
    out = tmp_path / "out"
    if problem == "inside the recording":
        out = live / "raw-test"
    elif problem == "the recording itself":
        out = tmp_path / "collector" / "." / "data"
    args = ["bybit_b", str(out), "--seconds", "3600"]
    if problem == "unknown group":
        args[0] = "nope"
    elif problem == "folder exists":
        out.mkdir()
    elif problem == "too short":
        args[-1] = "3600"            # one interval, but no minute for the fetch: only the new minimum refuses it
    r = subprocess.run([sys.executable, str(OPS / "tools" / "measure_raw.py"), *args, "--series", str(series),
                        "--live-data", str(live)], capture_output=True, text=True, timeout=30)
    assert r.returncode != 0 and says in r.stderr, r.stdout + r.stderr
    assert not (out / "logs").exists()                                    # nothing recorded


def test_the_measurement_writes_what_the_live_recorder_writes():
    """The same checkpoint and maintenance settings as run_collector.py, or the sizes miss their files."""
    live = (OPS / "collector" / "run_collector.py").read_text()
    import measure_raw as mr
    assert f"checkpoint_interval={mr.CHECKPOINT_INTERVAL}," in live
    assert f"maintenance_interval={mr.MAINTENANCE_INTERVAL}," in live


HOUR_MS = 1_798_545_600_000                # 29 Dec 2026 04:00 UTC


class _FakeStreamer:
    """Stands in for LOBStreamer: writes the tables it is given ({table: [row times in ms]}), fires the
    stop timer mid-run unless told not to (as an early Ctrl+C would), then returns as a stop would."""
    tables, fire, last_kw, timer, delay = {}, True, None, None, None

    def __init__(self, **kw):
        self.kw = kw
        _FakeStreamer.last_kw = kw

    def run(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        for table, times in self.tables.items():
            p = Path(self.kw["output_dir"]) / table / "bybit" / "ALL" / "2026-12-29-040000.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({"timestamp_ms": pa.array(times, pa.int64())}), p)
        if self.fire and _FakeStreamer.timer is not None:
            _FakeStreamer.timer.fn()


class _Timer:
    """threading.Timer, but fired by the fake streamer during its run."""
    def __init__(self, secs, fn):
        self.fn, self.daemon = fn, False
        _FakeStreamer.delay = secs

    def start(self):
        _FakeStreamer.timer = self


GOOD = {"raw": [HOUR_MS + 1], "checkpoints": [HOUR_MS + 10_500, HOUR_MS + 10_900]}    # one checkpoint, two assets


def _measure(tmp_path, monkeypatch, tables, fire=True, clock=None, series_extra=None, out=None, seconds=None):
    import crypto_lob_stream
    import measure_raw as mr
    monkeypatch.setattr(_FakeStreamer, "tables", tables)
    monkeypatch.setattr(_FakeStreamer, "fire", fire)
    monkeypatch.setattr(_FakeStreamer, "timer", None)
    monkeypatch.setattr(_FakeStreamer, "delay", None)
    monkeypatch.setattr(crypto_lob_stream, "LOBStreamer", _FakeStreamer)
    monkeypatch.setattr(mr.threading, "Timer", _Timer)
    monkeypatch.setattr(mr.os, "kill", lambda pid, sig: None)
    if clock is not None:
        ticks = iter(clock)
        monkeypatch.setattr(mr.time, "monotonic", lambda: next(ticks))
    series = tmp_path / "series.json"
    series.write_text(json.dumps({"groups": {"bybit_b": []}, **(series_extra or {})}))
    monkeypatch.setattr(sys, "argv", ["measure_raw.py", "bybit_b", str(out or tmp_path / "out"), "--series", str(series),
                                      "--live-data", str(tmp_path / "live")] + (["--seconds", str(seconds)] if seconds else []))
    mr.main()
    return mr


@pytest.mark.parametrize("tables,says", [
    ({}, "no raw messages were written"),
    ({"connections": [HOUR_MS]}, "no raw messages were written"),       # a connection log alone
    ({"raw": [HOUR_MS]}, "no checkpoint was completed"),                 # raw, but the checkpoint never finished
], ids=["nothing", "only a connection log", "no complete checkpoint"])
def test_a_run_without_a_full_sample_fails(tmp_path, monkeypatch, tables, says):
    with pytest.raises(SystemExit, match=says):
        _measure(tmp_path, monkeypatch, tables)


def test_a_run_stopped_before_its_time_fails(tmp_path, monkeypatch):
    """Ctrl+C or a signal before --seconds: too short a sample, so no figures at all."""
    with pytest.raises(SystemExit, match="stopped before"):
        _measure(tmp_path, monkeypatch, GOOD, fire=False)


def test_a_full_run_reports_with_the_live_recorders_settings(tmp_path, monkeypatch, capsys):
    mr = _measure(tmp_path, monkeypatch, GOOD, series_extra={"flush_interval": 30})
    out = capsys.readouterr().out
    assert "GB a day" in out
    assert "(1 per asset in the run, 24 a day)" in out       # the checkpoint counts reached the report
    assert _FakeStreamer.delay == mr.MIN_SECONDS                 # the stop timer runs the default length
    live = (OPS / "collector" / "run_collector.py").read_text()
    kw = _FakeStreamer.last_kw                       # what the recorder was really given
    assert f"checkpoint_interval={kw['checkpoint_interval']}," in live
    assert f"maintenance_interval={kw['maintenance_interval']}," in live
    assert 'flush_interval=int(CONFIG.get("flush_interval", 120))' in live and kw["flush_interval"] == 30
    assert kw["keep_raw"] is True


def test_the_rate_counts_recording_time_not_the_final_flush(tmp_path, monkeypatch):
    """The stop timer fires after 600 s of recording; the flush after it takes another 60. The daily
    rate is divided by the 600: checked on the number report() is given, not only on the message."""
    import measure_raw as mr
    given = []
    real = mr.report
    monkeypatch.setattr(mr, "report", lambda found, seconds, checkpoints=0: given.append(seconds) or real(found, seconds, checkpoints))
    _measure(tmp_path, monkeypatch, GOOD, clock=[100.0, 700.0, 760.0, 760.0])     # start, stop signal, after the flush
    assert given == [600.0]


def test_the_stop_timer_runs_for_the_seconds_asked(tmp_path, monkeypatch):
    _measure(tmp_path, monkeypatch, GOOD, seconds=7200)
    assert _FakeStreamer.delay == 7200


def _checkpoint_file(root, asset, times, rows=1):
    import pyarrow as pa
    import pyarrow.parquet as pq
    p = root / "checkpoints" / "bybit" / asset / "f.parquet"
    p.parent.mkdir(parents=True)
    pq.write_table(pa.table({"timestamp_ms": pa.array([t for t in times for _ in range(rows)], pa.int64())}), p)
    return p.stat().st_size


def test_checkpoints_are_counted_from_the_data_and_scaled_by_the_day(tmp_path):
    """Two checkpoints of one asset in a run: its day is the size of one times 24, not a rate over
    the run's seconds."""
    import measure_raw as mr
    size = _checkpoint_file(tmp_path, "BTCUSDT", [HOUR_MS + 10_200, HOUR_MS + 10_700, HOUR_MS + 3_610_100, HOUR_MS + 3_610_800])
    assert mr.checkpoint_counts(tmp_path) == {"bybit/BTCUSDT": (2, size)}
    line = mr.report({"checkpoints": 2_000_000_000}, 3660, {"bybit/BTCUSDT": (2, 2_000_000_000)})[0]
    assert "24.00 GB a day" in line and "(2 per asset in the run, 24 a day)" in line      # 1 GB each, 24 a day


def test_an_asset_missing_from_a_checkpoint_doesnt_lower_the_estimate(tmp_path):
    """A fetch timed out for one asset: the slot holds BTC's book and not ETH's. Each asset is scaled by
    its own count, so the missing book adds nothing and takes nothing away."""
    import measure_raw as mr
    btc = _checkpoint_file(tmp_path, "BTCUSDT", [HOUR_MS + 10_200, HOUR_MS + 3_610_100], rows=200)
    eth = _checkpoint_file(tmp_path, "ETHUSDT", [HOUR_MS + 10_300], rows=200)                # missed the second
    counts = mr.checkpoint_counts(tmp_path)
    assert counts == {"bybit/BTCUSDT": (2, btc), "bybit/ETHUSDT": (1, eth)}
    line = mr.report({"checkpoints": 2_500_000_000}, 7260, {"bybit/BTCUSDT": (2, 2_000_000_000), "bybit/ETHUSDT": (1, 500_000_000)})[0]
    assert "36.00 GB a day" in line and "(1-2 per asset in the run, 24 a day)" in line   # (1 + 0.5) GB x 24; one count for both gives 30


def test_the_measurement_reports_peak_memory_in_megabytes():
    """keep_raw holds messages in memory until each flush: the tool reports the peak, in MB. In a
    process of its own, a 200 MB block must raise the peak by about 200: not 1024 times that."""
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import measure_raw as mr\n"
            "before = mr.peak_mb()\n"
            "block = bytearray(200 * 1024 * 1024)\n"
            "for i in range(0, len(block), 4096): block[i] = 1\n"
            "print(mr.peak_mb() - before)\n")
    r = subprocess.run([sys.executable, "-c", code, str(OPS / "tools")], capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    # about 200 when the unit is right; a missing / 1024 gives about 205,000, a double one 0.2. A peak carried
    # over from the parent (ru_maxrss survives exec, and pytest is large) would hide the block: it gave 0 here
    assert 150 < float(r.stdout) < 300, r.stdout


def test_a_quoted_tilde_is_written_where_it_was_checked(tmp_path, monkeypatch):
    """Run from inside the live data with '~/raw-test' in quotes: checked as ~/raw-test, it must be
    written there too, not to ./~/raw-test inside the live data."""
    home, live = tmp_path / "home", tmp_path / "home" / "collector" / "data"
    live.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(live)
    import crypto_lob_stream
    import measure_raw as mr
    monkeypatch.setattr(_FakeStreamer, "tables", GOOD)
    monkeypatch.setattr(_FakeStreamer, "fire", True)
    monkeypatch.setattr(crypto_lob_stream, "LOBStreamer", _FakeStreamer)
    monkeypatch.setattr(mr.threading, "Timer", _Timer)
    monkeypatch.setattr(mr.os, "kill", lambda pid, sig: None)
    series = tmp_path / "series.json"
    series.write_text(json.dumps({"groups": {"bybit_b": []}}))
    monkeypatch.setattr(sys, "argv", ["measure_raw.py", "bybit_b", "~/raw-test", "--series", str(series),
                                      "--live-data", str(live)])
    mr.main()
    assert (home / "raw-test" / "raw").is_dir()
    assert not (live / "~").exists()
