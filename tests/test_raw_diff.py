"""compare/raw_diff.py counts rows in both recordings, in one only, and near minute ends."""
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import raw_diff  # noqa: E402

DAY = date(2026, 12, 19)
T = int(datetime(2026, 12, 19, tzinfo=timezone.utc).timestamp() * 1000)


def _write(root, name, rows):
    f = root / "depth" / "kraken" / "ETH" / "USD" / f"{name}.parquet"
    f.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, schema={"timestamp_ms": pl.Int64, "exchange_ts": pl.Int64, "side": pl.String,
                               "price": pl.Float64, "quantity": pl.Float64}, orient="row").write_parquet(f)


def _rec(tmp_path):
    m = 60_000
    ours = [(T + 5, T + 1, "bid", 1.0, 1.0), (T + 6, T + 1, "bid", 1.0, 1.0),     # repeated: counted twice
            (T + m - 40, T + m - 50, "ask", 2.0, 1.0), (T + 2 * m - 20, T + 2 * m - 30, "bid", 3.0, 0.0),
            (T + 2 * m - 10, T + 2 * m - 60, "bid", 4.0, 1.0)]                     # exchange time goes back
    theirs = [(T + 9, T + 1, "bid", 1.0, 1.0), (T + m - 30, T + m - 50, "ask", 2.0, 1.0),
              (T + 2 * m - 15, T + 2 * m - 30, "bid", 3.0, 0.0), (T + 5 * m, T + 5 * m - 1, "bid", 5.0, 1.0)]
    _write(tmp_path / "ours", "2026-12-19", ours)
    _write(tmp_path / "theirs", "2026-12-19-235959", theirs[:2])
    _write(tmp_path / "theirs", "2026-12-20-000000", theirs[2:])      # the day's last hour, named by its end
    return raw_diff.rows(tmp_path / "ours", "kraken.ETHUSD", DAY), raw_diff.rows(tmp_path / "theirs", "kraken.ETHUSD", DAY)


def test_rows_in_both_and_in_one_only_are_counted_with_repeats(tmp_path):
    a, b = _rec(tmp_path)
    assert raw_diff.compare_rows(a, b) == {"ours": 5, "theirs": 4, "both": 3, "ours_only": 2, "theirs_only": 1}


def test_exchange_time_going_back_in_the_order_received_is_counted(tmp_path):
    a, b = _rec(tmp_path)
    assert raw_diff.goes_back(a) == 1 and raw_diff.goes_back(b) == 0


def test_minutes_with_a_row_in_one_recording_only_near_their_end(tmp_path):
    a, b = _rec(tmp_path)
    m0 = T // 60_000
    assert raw_diff.window_minutes(a, b) == {m0 + 1, m0 + 4}           # 4.0 at 60 ms before 00:02; 5.0 1 ms before 00:05
    assert raw_diff.window_minutes(a, b, 25) == {m0 + 4}


def test_a_missing_recording_stops(tmp_path):
    import pytest
    with pytest.raises(SystemExit, match="no depth files"):
        raw_diff.rows(tmp_path, "kraken.ETHUSD", DAY)
