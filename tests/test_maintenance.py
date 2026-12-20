"""Planned maintenance: quiet alerts for the exchange concerned, for as long as announced, and no longer."""
import importlib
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
    monkeypatch.setattr(h, "STATE", tmp_path / "health_state.json")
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
    ok, summary, problems = app.h.run()
    app.h.alert(ok, summary, problems)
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


def test_one_bad_check_and_the_old_state_file(app, monkeypatch):
    (app.dir / "health_state.json").write_text('{"fails": 5, "alerted": false}')
    check(app, monkeypatch, T0 + 9 * HOUR, kraken=2000)
    check(app, monkeypatch, T0 + 9 * HOUR + 300)
    assert app.sent == []


def test_an_unreadable_list_hides_nothing(app, monkeypatch):
    (app.dir / "maintenance.json").write_text("{oops")
    for k in range(2):
        ok, _ = check(app, monkeypatch, T0 + HOUR + k * 300, coinbase=2000)
    assert not ok and len(app.sent) == 1


@pytest.mark.parametrize("rows, hours", [
    ([{}], 1.5),                                                                            # announced end + 30 minutes
    ([{}, {"timestamp_ms": T0 * 1000, "end_ms": (T0 + 3 * HOUR) * 1000}], 3.5),            # extended
    ([{}, {"state": "removed", "timestamp_ms": (T0 - 60) * 1000}], 0),                      # called off
    ([{}, {"state": "removed", "timestamp_ms": (T0 + 60) * 1000}], 1.5),                    # Kraken: it has started
    ([{"exchange": "okx"}, {"exchange": "okx", "state": "removed", "timestamp_ms": (T0 + 1800) * 1000}], 1),   # over early
    ([{"end_ms": None}], 2.5),
    ([{"end_ms": (T0 + 90 * HOUR) * 1000}], 12.5),                                          # never longer than 12 hours
    ([{"affects": "spot_rest"}], 0), ([{"affects": "trading bot"}], 0), ([{"affects": ""}], 1.5)])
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
    for f in (OPS / "collector").glob("*.*"):
        if f.name != "__pycache__":
            assert f"collector/{f.name}" in setup, f.name
