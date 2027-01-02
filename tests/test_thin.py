"""compare/thin.py: their 20 ms Bybit book as a 100 ms stream would have delivered it."""
import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import thin  # noqa: E402


def _rows(rows):
    """(exchange_ts, receive ms, side, price, size, update id) per row."""
    return pl.DataFrame([{"timestamp_ms": rx, "exchange_ts": ex, "exchange": "bybit", "asset": "ETHUSDT",
                          "side": side, "price": p, "quantity": q, "first_update_id": u, "last_update_id": u}
                         for ex, rx, side, p, q, u in rows])


NO_SNAPSHOTS = pl.Series([], dtype=pl.Int64)


def test_a_window_becomes_one_batch_of_each_levels_last_size_at_its_end():
    d = _rows([(1_000, 1_110, "bid", 5.0, 1.0, 11), (1_020, 1_130, "bid", 5.0, 2.0, 12),
               (1_040, 1_150, "ask", 6.0, 3.0, 13), (1_060, 1_170, "bid", 5.0, 0.0, 14)])
    out, n = thin.thin(d, NO_SNAPSHOTS)
    assert n == {"rows_in": 4, "rows_out": 2, "windows": 1, "windows_at_a_snapshot": 0, "floor": 1_210}
    assert out["quantity"].to_list() == [3.0, 0.0]                 # the ask, then the bid's last: removed
    assert out["exchange_ts"].to_list() == [1_100, 1_100]          # the window's end
    assert out["timestamp_ms"].to_list() == [1_210, 1_210]         # received 40 ms after its last update
    assert out["first_update_id"].to_list() == [11, 11] and out["last_update_id"].to_list() == [14, 14]
    assert out.columns == d.columns


def test_windows_are_kept_apart_and_in_order():
    d = _rows([(1_010, 1_120, "bid", 5.0, 1.0, 1), (1_110, 1_220, "bid", 5.0, 2.0, 2)])
    out, n = thin.thin(d, NO_SNAPSHOTS)
    assert n["windows"] == 2 and out["quantity"].to_list() == [1.0, 2.0]
    assert out["exchange_ts"].to_list() == [1_100, 1_200]
    assert out["first_update_id"].to_list() == [1, 2]              # each window links to the one before


def test_a_window_with_a_snapshot_arriving_in_it_is_not_delayed_past_the_snapshot():
    d = _rows([(1_000, 1_110, "bid", 5.0, 1.0, 1), (1_110, 1_220, "bid", 5.0, 2.0, 2)])
    out, n = thin.thin(d, pl.Series([1_150]))                      # received between 1_110 and 1_210
    assert n["windows_at_a_snapshot"] == 1
    assert out["exchange_ts"].to_list() == [1_000, 1_200]          # the first kept at its own time
    assert out["timestamp_ms"].to_list() == [1_149, 1_310]         # received just before the snapshot


def test_the_copy_thins_depth_copies_the_rest_and_never_writes_to_their_folder(tmp_path, monkeypatch):
    import pytest
    src, dst = tmp_path / "theirs", tmp_path / "thinned"
    sub = thin.folder("bybit_linear.ETHUSDT")
    for table, df in (("depth", _rows([(1_000, 1_110, "bid", 5.0, 1.0, 1), (1_020, 1_130, "bid", 5.0, 2.0, 2)])),
                      ("snapshots", pl.DataFrame({"timestamp_ms": [5_000], "price": [5.0]})),
                      ("trades", pl.DataFrame({"trade_time": [1_005], "price": [5.0]}))):
        (src / table / sub).mkdir(parents=True)
        df.write_parquet(src / table / sub / "2026-12-19-010000.parquet")
    monkeypatch.setattr("sys.argv", ["thin.py", "--theirs", str(src), "--out", str(dst), "--series", "bybit_linear.ETHUSDT"])
    thin.main()
    name = "2026-12-19-010000.parquet"
    assert pl.read_parquet(dst / "depth" / sub / name)["quantity"].to_list() == [2.0]
    for table in ("snapshots", "trades"):
        assert (dst / table / sub / name).read_bytes() == (src / table / sub / name).read_bytes()
    monkeypatch.setattr("sys.argv", ["thin.py", "--theirs", str(src), "--out", str(src), "--series", "bybit_linear.ETHUSDT"])
    with pytest.raises(SystemExit, match="new folder"):
        thin.main()



def test_receive_times_never_go_back_though_the_delay_drops():
    """The delay drops from 150 ms to 20 ms between two windows: moved by their own delays, the second
    batch would be received before the first, and export, which applies Bybit's rows by receive time,
    would apply it first: a gap."""
    d = _rows([(1_050, 1_200, "bid", 5.0, 1.0, 1), (1_150, 1_170, "bid", 5.0, 2.0, 2)])
    out, n = thin.thin(d, NO_SNAPSHOTS)
    rx = out["timestamp_ms"].to_list()
    assert rx == sorted(rx) and out["quantity"].to_list() == [1.0, 2.0]
    out2, _ = thin.thin(_rows([(1_250, 1_270, "bid", 5.0, 3.0, 3)]), NO_SNAPSHOTS, floor=n["floor"])
    assert out2["timestamp_ms"][0] >= n["floor"]                   # and on into the next file

