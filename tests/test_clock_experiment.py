"""compare/clock_experiment.py: only the clock a book is placed by changes between its two builds."""
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import clock_experiment as ce  # noqa: E402

DAY = date(2026, 12, 19)
T = int(datetime(2026, 12, 19, tzinfo=timezone.utc).timestamp() * 1000)


def _recording(root: Path, name: str):
    """Kraken BTC for the day before and the day, one file a day (as ours) or two (as theirs)."""
    for d in (DAY - timedelta(days=1), DAY):
        t0 = T - (86_400_000 if d < DAY else 0)
        # theirs: hourly files named by the hour's end, so the day's last hour is the next midnight's
        for stem in ([f"{d}"] if name == "ours" else [f"{d}-010000", f"{d + timedelta(days=1)}-000000"]):
            for table in ce.TABLES:
                f = root / table / "kraken" / "BTC" / "USD" / f"{stem}.parquet"
                f.parent.mkdir(parents=True, exist_ok=True)
                if table == "depth":                     # a later day lags more: 15 ms, then 25 ms
                    lag = 15 if d < DAY else 25
                    df = pl.DataFrame({"timestamp_ms": [t0 + 20 + (lag - 15), t0 + 40],
                                       "exchange_ts": [t0 + 5, None], "price": [1.0, 2.0]})
                elif table == "snapshots":
                    df = pl.DataFrame({"timestamp_ms": [t0 + 100], "price": [1.0]})
                else:
                    df = pl.DataFrame({"timestamp_ms": [t0 + 30], "trade_time": [t0 + 7]})
                df.write_parquet(f)


def test_the_exchange_build_moves_each_days_snapshots_by_that_days_delay_only(tmp_path):
    _recording(tmp_path / "rec", "ours")
    before = DAY - timedelta(days=1)
    lags = ce.copy(tmp_path / "rec", tmp_path / "out", ["kraken.BTCUSD"], [before, DAY], "exchange")
    assert lags == {"kraken.BTCUSD": {before: 15, DAY: 25}}           # each day its own, not pooled
    d = pl.read_parquet(tmp_path / "out" / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert d["timestamp_ms"].to_list() == [T + 30, T + 40] and d["exchange_ts"].to_list() == [T + 5, None]
    s = pl.read_parquet(tmp_path / "out" / "snapshots" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert s["timestamp_ms"].to_list() == [T + 100 - 25]
    s0 = pl.read_parquet(tmp_path / "out" / "snapshots" / "kraken" / "BTC" / "USD" / f"{before}.parquet")
    assert s0["timestamp_ms"].to_list() == [T - 86_400_000 + 100 - 15]
    t = pl.read_parquet(tmp_path / "out" / "trades" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert t["timestamp_ms"].to_list() == [T + 30]                    # trades unchanged
    rec = pl.read_parquet(tmp_path / "rec" / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert rec["timestamp_ms"].to_list() == [T + 30, T + 40]          # the recording is only read


def test_the_receive_build_places_updates_by_receive_time_and_takes_the_days_last_hour(tmp_path):
    _recording(tmp_path / "rec", "theirs")
    lags = ce.copy(tmp_path / "rec", tmp_path / "out", ["kraken.BTCUSD"], [DAY], "receive")
    assert lags == {"kraken.BTCUSD": {DAY: 0}}
    got = sorted(p.name for p in (tmp_path / "out" / "depth" / "kraken" / "BTC" / "USD").iterdir())
    # the hour ending at the next midnight is the day's; the one ending at this midnight is the day before's
    assert got == [f"{DAY}-010000.parquet", f"{DAY + timedelta(days=1)}-000000.parquet"]
    d = pl.read_parquet(tmp_path / "out" / "depth" / "kraken" / "BTC" / "USD" / got[0])
    assert d["exchange_ts"].to_list() == d["timestamp_ms"].to_list() == [T + 30, T + 40]
    s = pl.read_parquet(tmp_path / "out" / "snapshots" / "kraken" / "BTC" / "USD" / got[0])
    assert s["timestamp_ms"].to_list() == [T + 100]                   # snapshots as recorded


def test_a_file_named_at_midnight_belongs_to_the_day_before():
    from datetime import date as d_
    assert ce.file_day(Path("2026-12-20-000000.parquet")) == d_(2026, 12, 19)
    assert ce.file_day(Path("2026-12-20-010000.parquet")) == d_(2026, 12, 20)
    assert ce.file_day(Path("2026-12-20.parquet")) == d_(2026, 12, 20)


def test_a_missing_series_stops_the_experiment(tmp_path):
    import pytest
    (tmp_path / "rec").mkdir()
    with pytest.raises(SystemExit, match="no depth files"):
        ce.copy(tmp_path / "rec", tmp_path / "out", ["kraken.BTCUSD"], [DAY], "exchange")


def test_the_day_rules_read_that_day_only():
    t = [datetime(2026, 12, 19, tzinfo=timezone.utc) + timedelta(minutes=m) for m in range(-5, 1445)]
    f = pl.DataFrame({"time": t, "qc_book_valid_frac": [1.0] * len(t), "book_depth_2bps_min": [float(i % 17) for i in range(len(t))],
                      "book_spread_bps_last": [1.0] * len(t), "mid_last": [100.0] * len(t)}) \
        .with_columns(pl.col("time").dt.cast_time_unit("ms"))
    r = ce.day_rules(f, f, DAY, 0.01)
    assert r["minutes"] == 1440
    assert r["R1"]["level"] == "close" and r["R4"]["level"] == "close"
