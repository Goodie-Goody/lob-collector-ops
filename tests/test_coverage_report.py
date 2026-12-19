"""What the daily coverage report calls an outage."""
from datetime import date, datetime, timezone

import polars as pl
import upload_daily as u

LO, HI = 0, 86400
FULL = set(range(HI))


def _outages(silent, snapshots):
    heard = FULL - set(silent)
    found, _ = u.classify(heard, set(snapshots), LO, HI)
    return sorted(found + u.short_outages(heard, set(snapshots), LO, HI))


def test_a_clean_day_has_none():
    assert _outages([], []) == []


def test_short_reconnects_count():
    assert _outages([1000], [1001]) == [1]
    assert _outages([1000, 1001], [1005]) == [2]                   # Binance: the snapshot comes seconds later
    assert _outages([1000, 5000, 5001], [1001, 5002]) == [1, 2]


def test_a_longer_outage_is_counted_once():
    assert _outages(range(1000, 1005), [1005]) == [5]


def test_a_quiet_coin_is_not_blamed():
    assert _outages([1000, 2000, 2001, 3000], []) == []
    assert _outages([1000, 2000, 2001, 3000], [50_000]) == []


def test_a_whole_day_is_measured_from_the_recorder_files(tmp_path, monkeypatch):
    day, t0 = date(2026, 12, 18), int(datetime(2026, 12, 18, tzinfo=timezone.utc).timestamp())
    silent = {30_000, 30_001, 50_000, *range(60_000, 60_005), *range(70_000, 70_003)}

    def save(table, name, ts, early=None):
        p = tmp_path / "data" / table / "bybit" / "BTCUSDT" / f"{name}.parquet"
        p.parent.mkdir(parents=True)
        pl.DataFrame({"timestamp_ms": ts, "exchange_ts": [x + 250 if x == early else x - 100 for x in ts]}).write_parquet(p)
    save("depth", "2026-12-19-000010", [(t0 + i) * 1000 + 300 for i in range(86400) if i not in silent],
         early=(t0 + 10) * 1000 + 300)
    save("snapshots", "2026-12-18-235900", [(t0 + i) * 1000 for i in (30_002, 50_001, 60_005)])
    save("checkpoints", "2026-12-18-235900", [(t0 + 70_003) * 1000])      # ends a quiet spell by chance: no outage
    monkeypatch.setattr(u, "DATA", tmp_path / "data")
    rows = u.build_day(day, tmp_path / "out")[1]
    row = next(r for r in rows if r["table"] == "depth")
    assert (row["outages"], row["outage_s"], row["longest_outage_s"]) == (3, 8, 5)
    assert (row["quiet_s"], row["delay_min_s"], row["delay_max_s"]) == (3, -0.25, 0.1)
    assert {r["table"] for r in rows} == {"depth", "snapshots", "checkpoints"}


def test_the_running_summary_is_written_twice_with_the_same_content(tmp_path, monkeypatch):
    monkeypatch.setattr(u, "STAGE", tmp_path)
    rows = [{"day": "2026-12-15", "series": "depth/okx/BTC-USDT", "available_pct": "99.85", "outages": "7"},
            {"day": "2026-12-16", "series": "depth/okx/BTC-USDT", "available_pct": "", "outages": "0", "new": "1"}]
    csv_file, parquet_file = u.write_summary(rows)
    c, p = pl.read_csv(csv_file), pl.read_parquet(parquet_file)
    assert c.columns == p.columns == ["day", "series", "available_pct", "outages", "new"]
    assert p["available_pct"].to_list() == c["available_pct"].to_list() == [99.85, None]
