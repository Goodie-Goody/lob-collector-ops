"""compare/clock_experiment.py: only the clock changes between its two builds."""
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
        for part in (["000000"] if name == "ours" else ["005959", "235959"]):
            stem = f"{d}" if name == "ours" else f"{d}-{part}"
            for table in ce.TABLES:
                f = root / table / "kraken" / "BTC" / "USD" / f"{stem}.parquet"
                f.parent.mkdir(parents=True, exist_ok=True)
                if table == "depth":
                    df = pl.DataFrame({"timestamp_ms": [t0 + 20, t0 + 40], "exchange_ts": [t0 + 5, None],
                                       "price": [1.0, 2.0]})
                elif table == "snapshots":
                    df = pl.DataFrame({"timestamp_ms": [t0 + 100], "price": [1.0]})
                else:
                    df = pl.DataFrame({"timestamp_ms": [t0 + 30], "trade_time": [t0 + 7]})
                df.write_parquet(f)


def test_the_exchange_clock_moves_book_times_only(tmp_path):
    _recording(tmp_path / "rec", "ours")
    lags = ce.copy(tmp_path / "rec", tmp_path / "out", ["kraken.BTCUSD"], [DAY - timedelta(days=1), DAY], "exchange")
    assert lags == {"kraken.BTCUSD": 15}                              # receive 20 against exchange 5
    d = pl.read_parquet(tmp_path / "out" / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert d["timestamp_ms"].to_list() == [T + 5, T + 40]             # an update without one keeps its own
    s = pl.read_parquet(tmp_path / "out" / "snapshots" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert s["timestamp_ms"].to_list() == [T + 100 - 15]
    t = pl.read_parquet(tmp_path / "out" / "trades" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert t["timestamp_ms"].to_list() == [T + 30]                    # trades unchanged
    rec = pl.read_parquet(tmp_path / "rec" / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet")
    assert rec["timestamp_ms"].to_list() == [T + 20, T + 40]          # the recording is only read


def test_the_control_copies_as_recorded_and_finds_their_timed_files(tmp_path):
    _recording(tmp_path / "rec", "theirs")
    lags = ce.copy(tmp_path / "rec", tmp_path / "out", ["kraken.BTCUSD"], [DAY], "receive")
    assert lags == {"kraken.BTCUSD": 0}
    got = sorted(p.name for p in (tmp_path / "out" / "depth" / "kraken" / "BTC" / "USD").iterdir())
    assert got == [f"{DAY}-005959.parquet", f"{DAY}-235959.parquet"]
    assert pl.read_parquet(tmp_path / "out" / "depth" / "kraken" / "BTC" / "USD" / got[0])["timestamp_ms"].to_list() \
        == [T + 20, T + 40]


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
