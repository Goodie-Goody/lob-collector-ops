"""Planned maintenance: quiet alerts for the exchange concerned, for as long as announced, and no longer."""
import importlib
from pathlib import Path
from datetime import datetime, timezone
import json
import sys
import time
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import OPS

T0 = 1_797_692_400          # 2026-12-19 15:00 UTC
HOUR = 3600


@pytest.fixture
def app(tmp_path, monkeypatch):
    """check_health and maintenance in an empty collector folder, with the messages it would send."""
    monkeypatch.syspath_prepend(str(OPS / "collector"))
    sent = []
    monkeypatch.setitem(sys.modules, "notify", types.SimpleNamespace(send=lambda s, b: sent.append(s) or True))
    for name in ("maintenance", "check_health"):
        monkeypatch.delitem(sys.modules, name, raising=False)
    m, h = importlib.import_module("maintenance"), importlib.import_module("check_health")
    monkeypatch.setattr(m, "APP", tmp_path)
    monkeypatch.setattr(h, "APP", tmp_path)
    monkeypatch.setattr(h, "STATE", tmp_path / "alerts.json")
    monkeypatch.setattr(h.shutil, "disk_usage", lambda p: types.SimpleNamespace(free=50e9))
    (tmp_path / "maintenance.json").write_text((OPS / "collector/maintenance.json").read_text())
    (tmp_path / "series.json").write_text(json.dumps({"groups": {
        "a": [{"exchange": "coinbase", "assets": ["BTC-USD"]}, {"exchange": "kraken", "assets": ["BTC/USD"]}]}}))
    return types.SimpleNamespace(dir=tmp_path, m=m, h=h, sent=sent)


def check(app, monkeypatch, now, **silent):
    """One health check at `now`, with the given exchanges silent for that many seconds."""
    monkeypatch.setattr(app.h.time, "time", lambda: now)
    seen = {f"{ex}:BTCUSD": dict.fromkeys(("depth", "trade"), now - silent.get(ex, 1)) for ex in ("coinbase", "kraken")}
    (app.dir / "status-a.json").write_text(json.dumps({"started": now - 500, "written": now, "last_seen": seen}))
    ok, summary, problems, quiet = app.h.check()
    app.h.alert(ok, summary, problems, quiet)
    return ok, summary


def notice(app, **kw):
    row = {"timestamp_ms": (T0 - HOUR) * 1000, "exchange": "kraken", "asset": "ALL", "notice_id": "1", "state": "scheduled",
           "start_ms": T0 * 1000, "end_ms": (T0 + HOUR) * 1000, "affects": "spot_ws", "title": "t", "url": ""} | kw
    d = app.dir / "data/maintenance" / row["exchange"] / "ALL"
    d.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist([row]), d / f"{len(list(d.iterdir()))}.parquet")


def test_the_coinbase_upgrade(app, monkeypatch):
    for minute in range(20, 265, 5):                                        # 15:20 to 19:25, announced until 19:00
        ok, summary = check(app, monkeypatch, T0 + minute * 60, coinbase=2000)
        assert ok and "planned maintenance: coinbase silent, alerts back at 19:30 UTC" in summary
    assert app.sent == []
    for minute in (270, 275, 280):                                          # still silent at 19:30
        check(app, monkeypatch, T0 + minute * 60, coinbase=2000)
    assert app.sent == ["PROBLEM: coinbase:BTCUSD depth: silent 2000s"]
    check(app, monkeypatch, T0 + 285 * 60)
    assert app.sent[1:] == ["RECOVERED: collector healthy again"]


def test_another_exchange_still_alerts_and_so_does_a_second_one(app, monkeypatch):
    for k in range(3):
        check(app, monkeypatch, T0 + HOUR + k * 300, coinbase=2000, kraken=2000)      # coinbase is planned, kraken is not
    assert app.sent == ["PROBLEM: kraken:BTCUSD depth: silent 2000s"]
    for k in range(3):
        check(app, monkeypatch, T0 + 6 * HOUR + k * 300, coinbase=2000, kraken=2000)  # now neither is
    assert app.sent[1:] == ["PROBLEM: coinbase:BTCUSD depth: silent 2000s"]


def test_one_bad_check_sends_nothing(app, monkeypatch):
    check(app, monkeypatch, T0 + 9 * HOUR, kraken=2000)
    check(app, monkeypatch, T0 + 9 * HOUR + 300)
    assert app.sent == []


RECOVERED = "RECOVERED: collector healthy again"


def test_the_all_clear_is_never_lost(app, monkeypatch):
    late = T0 + 9 * HOUR                                                    # no maintenance then
    for k in range(2):
        check(app, monkeypatch, late + k * 300, kraken=2000)
    check(app, monkeypatch, late + 600, coinbase=2000)                      # kraken is back, coinbase fails once
    assert len(app.sent) == 1
    check(app, monkeypatch, late + 900)
    assert app.sent[1:] == [RECOVERED]


def test_the_all_clear_while_another_is_in_maintenance(app, monkeypatch):
    for k in range(2):
        check(app, monkeypatch, T0 + HOUR + k * 300, coinbase=2000, kraken=2000)
    check(app, monkeypatch, T0 + HOUR + 600, coinbase=2000)                 # kraken is back, coinbase still planned
    assert app.sent[1:] == [RECOVERED]


def test_down_before_its_own_maintenance_started(app, monkeypatch):
    for k in range(2):
        check(app, monkeypatch, T0 - 900 + k * 300, coinbase=2000)
    for minute in range(5, 260, 5):
        check(app, monkeypatch, T0 + minute * 60, coinbase=2000)
    assert len(app.sent) == 1                                               # quiet, but not called recovered
    check(app, monkeypatch, T0 + 265 * 60)
    assert app.sent[1:] == [RECOVERED]


def test_a_message_that_could_not_be_sent_is_tried_again(app, monkeypatch):
    works = []
    monkeypatch.setattr(sys.modules["notify"], "send", lambda s, b: app.sent.append(s) or bool(works))
    for k in range(3):
        check(app, monkeypatch, T0 + 9 * HOUR + k * 300, kraken=2000)
    assert len(app.sent) == 2
    works.append(1)
    check(app, monkeypatch, T0 + 9 * HOUR + 900, kraken=2000)
    check(app, monkeypatch, T0 + 9 * HOUR + 1200, kraken=2000)
    assert len(app.sent) == 3


def test_an_unreadable_list_hides_nothing(app, monkeypatch):
    (app.dir / "maintenance.json").write_text("{oops")
    for k in range(2):
        check(app, monkeypatch, T0 + HOUR + k * 300, coinbase=2000)
    assert any("coinbase" in p for p in app.h.run()[2]) and len(app.sent) == 1


def test_a_notice_is_not_proof_that_prices_are_saved(app, monkeypatch):
    notice(app)
    now = time.time()
    (app.dir / "status-a.json").write_text(json.dumps({"started": now - 5000, "written": now, "last_seen": {
        f"{ex}:BTCUSD": {"depth": now, "trade": now} for ex in ("coinbase", "kraken")}}))
    assert app.h.run()[2] == ["no Parquet file written in the last 10 min"]


@pytest.mark.parametrize("rows, hours", [
    ([{}], 1.5),                                                                            # announced end + 30 minutes
    ([{}, {"timestamp_ms": T0 * 1000, "end_ms": (T0 + 3 * HOUR) * 1000}], 3.5),            # extended
    ([{}, {"state": "removed", "timestamp_ms": (T0 - 60) * 1000}], 0),                      # called off
    ([{}, {"state": "removed", "timestamp_ms": (T0 + 60) * 1000}], 1.5),                    # Kraken: it has started
    ([{"exchange": "okx"}, {"exchange": "okx", "state": "removed", "timestamp_ms": (T0 + 1800) * 1000}], 1),   # over early
    ([{"end_ms": None}], 2.5),
    ([{"end_ms": (T0 + 90 * HOUR) * 1000}], 12.5),                                          # never longer than 12 hours
    ([{"affects": "spot_rest"}], 0), ([{"affects": "trading bot"}], 0), ([{"affects": ""}], 1.5),
    ([{"affects": "futures_ws, futures_trading"}], 0), ([{"affects": "spot_fix"}], 0), ([{"affects": "spot_ws, futures_ws"}], 1.5)])
def test_how_long_alerts_stay_quiet(app, monkeypatch, rows, hours):
    monkeypatch.setattr(app.m.time, "time", lambda: T0 + 1)
    for r in rows:
        notice(app, **r)
    ex = rows[0].get("exchange", "kraken")
    assert app.m.planned(T0 - 1) == {}
    assert app.m.planned(T0 + 1).get(ex, T0) == T0 + hours * HOUR
    assert ex not in app.m.planned(T0 + hours * HOUR)


def test_a_notice_outlives_its_file(app):
    later = int(time.time()) + 2 * HOUR
    notice(app, start_ms=later * 1000, end_ms=(later + HOUR) * 1000)
    assert "kraken" in app.m.planned(later + 1)
    for p in (app.dir / "data").rglob("*.parquet"):
        p.unlink()
    assert "kraken" in app.m.planned(later + 1)


def test_a_report_four_days_late_still_names_it(app):
    day = (int(time.time()) // 86400 - 4) * 86400
    notice(app, start_ms=(day + HOUR) * 1000, end_ms=(day + 2 * HOUR) * 1000)
    assert app.m.on_day("kraken", day, day + 86400) == "01:00-02:00"


def test_a_report_forty_days_late_still_names_it(app):
    """Uploads stopped for 40 days: the raw files are all still there, and so is the notice."""
    day = (int(time.time()) // 86400 - 40) * 86400
    notice(app, start_ms=(day + HOUR) * 1000, end_ms=(day + 2 * HOUR) * 1000)
    assert app.m.on_day("kraken", day, day + 86400) == "01:00-02:00"
    for p in (app.dir / "data").rglob("*.parquet"):
        p.unlink()          # the file it was announced in is uploaded and cleaned up, its own day is not
    assert app.m.on_day("kraken", day, day + 86400) == "01:00-02:00"
    when = datetime.fromtimestamp(day, timezone.utc).date().isoformat()
    (app.dir / "upload_state.json").write_text(json.dumps({"uploaded": {when: {}}}))
    assert app.m.on_day("kraken", day, day + 86400) == ""       # reported: now it may go


def test_health_check_and_upload_at_the_same_time(app):
    from concurrent.futures import ThreadPoolExecutor
    for k in range(20):
        notice(app, notice_id=str(k), start_ms=int(time.time() * 1000), end_ms=int(time.time() * 1000) + 1000 * k)
    with ThreadPoolExecutor(8) as pool:
        assert {len(r) for r in pool.map(lambda _: app.m._recorded(), range(40))} == {20}
    assert len(json.loads((app.dir / "maintenance_state.json").read_text())) == 20


def test_the_nightly_report_says_it_was_announced(app, monkeypatch):
    from datetime import date
    monkeypatch.delitem(sys.modules, "upload_daily", raising=False)
    up = importlib.import_module("upload_daily")
    monkeypatch.setattr(up, "APP", app.dir)
    note = " (maintenance announced for 15:00-19:00 UTC)"
    assert up.planned_note("depth/coinbase/BTC-USD", date(2026, 12, 19)) == note
    assert up.planned_note("depth/coinbase/BTC-USD", date(2026, 12, 20)) == ""
    assert up.planned_note("depth/kraken/BTC/USD", date(2026, 12, 19)) == ""


def test_setup_installs_everything_the_collector_imports():
    setup = (OPS / "oracle_setup.sh").read_text()
    import subprocess
    tracked = subprocess.run(["git", "ls-files", "collector"], cwd=OPS, capture_output=True, text=True).stdout.split()
    for f in map(Path, tracked):
        if True:
            assert f"collector/{f.name}" in setup, f.name


def test_a_restart_remembers_what_it_last_heard(tmp_path, monkeypatch):
    """A recorder restarted during an outage must not look freshly started to the health check,
    and the watchdog must not keep restarting it during announced maintenance."""
    import runpy
    app = tmp_path / "collector"
    app.mkdir()
    for f in ("run_collector.py", "series.json", "maintenance.py", "maintenance.json"):
        (app / f).write_text((OPS / "collector" / f).read_text())
    group = next(iter(json.loads((app / "series.json").read_text())["groups"]))
    (app / f"status-{group}.json").write_text(json.dumps({"last_seen": {"coinbase:BTCUSD": {"depth": 123.0}}}))
    monkeypatch.setattr(sys, "argv", ["run_collector.py", group])
    monkeypatch.delitem(sys.modules, "maintenance", raising=False)      # the copy in tmp_path, not the repo's
    monkeypatch.syspath_prepend(str(app))
    rc = runpy.run_path(str(app / "run_collector.py"))
    assert rc["last_seen"] == {"coinbase:BTCUSD": {"depth": 123.0}}
    assert rc["started"] == rc["launched"]                   # it had heard something: the usual grace
    (app / f"status-{group}.json").write_text(json.dumps({"last_seen": {}, "started": 1000.0}))
    never = runpy.run_path(str(app / "run_collector.py"))
    assert never["started"] == 1000.0 and never["launched"] > 1000.0    # never heard anything: no new grace
    rc["SERIES"][:] = [{"exchange": "coinbase", "assets": ["BTC-USD"]}]
    assert rc["in_maintenance"](T0 + HOUR) and not rc["in_maintenance"](T0 + 9 * HOUR)
    assert sys.modules["maintenance"].APP == app


def test_the_report_names_the_notice_although_the_day_is_marked_done_first(app):
    """The uploader marks a day done before it writes the report lines: the note is read before that."""
    import inspect
    sys.modules.pop("upload_daily", None)
    up = importlib.import_module("upload_daily")
    src = inspect.getsource(up.run_main)
    assert src.index("planned_note(") < src.index('st["uploaded"][day.isoformat()] =') < src.index('notes[r["series"]]')


def test_a_notice_without_an_end_that_crosses_midnight(app):
    day = (int(time.time()) // 86400 - 40) * 86400
    notice(app, start_ms=(day + 23 * HOUR) * 1000, end_ms=None)      # assumed to last two hours
    nxt = day + 86400
    assert app.m.on_day("kraken", nxt, nxt + 86400) == "23:00-01:00"
    for p in (app.dir / "data").rglob("*.parquet"):
        p.unlink()
    when = datetime.fromtimestamp(day, timezone.utc).date().isoformat()
    (app.dir / "upload_state.json").write_text(json.dumps({"uploaded": {when: {}}}))
    assert app.m.on_day("kraken", nxt, nxt + 86400) == "23:00-01:00"   # the second day is not reported yet

