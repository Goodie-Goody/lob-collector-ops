"""compare/explain.py prints where the recordings differ, in times and counts only."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import explain  # noqa: E402

T = datetime(2026, 12, 18, tzinfo=timezone.utc)
LO = int(T.timestamp() * 1000)


def _feats(n, known_from=0, depth_null=(), spread_wide=()):
    return pl.DataFrame([{"time": T + timedelta(minutes=i + 1), "qc_book_valid_frac": 1.0 if i >= known_from else 0.0,
                          "book_depth_2bps_min": None if i in depth_null else 10.0,
                          "book_spread_bps_last": 2.0 if i in spread_wide else 1.0, "mid_last": 100.0,
                          "qc_book_depth_2bps_coverage": 0.0 if i in depth_null else 1.0,
                          "ofi_book_l1_quote": float(i % 7), "ofi_book_l5_quote": float(i % 5),
                          "ofi_book_l10_quote": float(i % 3)}
                         for i in range(n)])


def test_it_names_each_difference_and_no_recorded_value(monkeypatch, capsys):
    ours, theirs = _feats(200), _feats(200, known_from=30, depth_null=range(50, 60), spread_wide=(100, 101))
    fund = {"ours": pl.DataFrame({"exchange_ts": [LO + 7 * 3_600_000 + 1, LO + 8 * 3_600_000 - 30_000],
                                  "funding_rate": [1e-4, 2e-4]}),
            "theirs": pl.DataFrame({"exchange_ts": [LO + 7 * 3_600_000 + 1], "funding_rate": [1.5e-4]})}
    monkeypatch.setattr(explain, "read_feats", lambda w, s: ours if w.name == "ours" else theirs)
    monkeypatch.setattr(explain, "read_perp", lambda w, s, t: fund[w.name])
    explain.explain(Path("/work"), "binance_futures.BTCUSDT")
    out = capsys.readouterr().out
    assert "book known in ours only: 30 minutes in 1 stretches" in out
    assert "18 Dec 00:00 to 18 Dec 00:30 UTC, 30 min" in out
    assert "R1 depth: missing in theirs only: 10 minutes" in out
    assert "R4 spread differs (both books known): 2 minutes" in out
    assert "R5 payment 18 Dec 08:00 UTC missed: theirs has no rate in the minute before" in out
    assert "R5 payment 18 Dec 16:00 UTC missed: neither has a rate in the minute before" in out
    assert "1 near 1e-5" in out                                  # 1e-4 against 1.5e-4
    for value in ("0.0001", "0.00015", "0.0002", "100.0", "10.0"):
        assert value not in out                                  # no recorded value is printed


def test_the_checks_after_the_results_are_marked_and_say_who_matches_the_exchange(monkeypatch, capsys):
    ours, theirs = _feats(200), _feats(200, known_from=30, depth_null=range(50, 60))
    pay = LO + 8 * 3_600_000
    fund = {"ours": pl.DataFrame({"exchange_ts": [pay - 30_000], "funding_rate": [2e-4]}),
            "theirs": pl.DataFrame({"exchange_ts": [pay - 30_000], "funding_rate": [2.5e-4]})}
    monkeypatch.setattr(explain, "read_feats", lambda w, s: ours if w.name == "ours" else theirs)
    monkeypatch.setattr(explain, "read_perp", lambda w, s, t: fund[w.name])
    monkeypatch.setattr(explain, "paid_rates", lambda s, lo, hi: {pay: 2e-4})
    explain.explain(Path("/work"), "bybit_linear.BTCUSDT", referee=True)
    out = capsys.readouterr().out
    after = out.index("added after the results")
    assert out.index("R5 payment") < after                    # the rules' own output comes first
    assert "2-bp band reached (theirs): mean 0.941 of each minute; minutes below 0.5: 10" in out[after:]
    assert "ofi_book_l1_quote: spearman 1.0000 over 170 minutes" in out[after:]
    assert "referee, ours: 1 payments; rate in force off the rate paid by a median 0.0e+00" in out[after:]
    assert "referee, theirs: 1 payments; rate in force off the rate paid by a median 5.0e-05" in out[after:]
    assert "the sources differ at 1 payments, 1 in the exchange's history; ours closer to the rate paid at 1, theirs at 0" \
        in out[after:]
    assert "R5 on payments whose minute before is known in both:" in out[after:]



def test_the_minute_boundary_check_counts_updates_near_each_minute_end(tmp_path, monkeypatch, capsys):
    """Minutes are cut by receive time, so an update just before a minute ends can fall in different
    minutes for the two recorders. The check reads our depth by the exchange's time."""
    folder = tmp_path / "depth" / "kraken" / "BTC" / "USD"
    folder.mkdir(parents=True)
    m = LO // 60_000
    ts = [(m + 3) * 60_000 - 10, (m + 3) * 60_000 - 80, (m + 7) * 60_000 - 50, (m + 9) * 60_000 + 100]
    pl.DataFrame({"exchange_ts": ts}).write_parquet(folder / "2026-12-18.parquet")
    assert explain.near_minute_end(tmp_path, "kraken.BTCUSD", 25) == ({m + 2}, {m // 1440})
    assert explain.near_minute_end(tmp_path, "kraken.BTCUSD", 100)[0] == {m + 2, m + 6}
    explain.boundary("R4 spread", {m + 2, m + 6}, {m + 1, m + 4}, {m + 2, m + 6, m + 4}, 100)
    assert "update in the last 100 ms in 100% of the 2 minutes that differ, 50% of the 2 others" in capsys.readouterr().out


def test_the_bybit_folder_is_found_too(tmp_path):
    folder = tmp_path / "depth" / "bybit_linear" / "BTCUSDT"
    folder.mkdir(parents=True)
    m = LO // 60_000
    pl.DataFrame({"exchange_ts": [(m + 1) * 60_000 - 5]}).write_parquet(folder / "2026-12-18.parquet")
    assert explain.near_minute_end(tmp_path, "bybit_linear.BTCUSDT", 25)[0] == {m}



def test_it_says_in_which_direction_depth_differs(monkeypatch, capsys):
    ours, theirs = _feats(100), _feats(100)
    theirs = theirs.with_columns(pl.when(pl.int_range(pl.len()) < 30).then(20.0).otherwise(pl.col("book_depth_2bps_min"))
                                 .alias("book_depth_2bps_min"))
    monkeypatch.setattr(explain, "read_feats", lambda w, s: ours if w.name == "ours" else theirs)
    explain.explain(Path("/work"), "kraken.BTCUSD")
    assert "of the 30 minutes differing by over 5%, ours is lower in 100%; median ours/theirs over all 100 minutes 1.0000" \
        in capsys.readouterr().out



def test_a_wrong_recording_folder_stops_instead_of_reading_as_no_late_updates(tmp_path):
    import pytest
    with pytest.raises(SystemExit, match="no depth folder"):
        explain.near_minute_end(tmp_path, "kraken.BTCUSD", 25)


def test_minutes_of_days_not_read_are_not_counted(capsys):
    day = LO // 60_000 // 1440
    read_day, other_day = day * 1440, (day + 1) * 1440
    explain.boundary("R4 spread", {read_day + 5, other_day + 5}, {read_day + 6, other_day + 6}, {read_day + 5}, 25,
                     read={day})
    assert "in 100% of the 1 minutes that differ, 0% of the 1 others" in capsys.readouterr().out


def _referee(monkeypatch, capsys, fund, paid):
    ours = theirs = _feats(200)
    monkeypatch.setattr(explain, "read_feats", lambda w, s: ours if w.name == "ours" else theirs)
    monkeypatch.setattr(explain, "read_perp", lambda w, s, t: fund[w.name])
    monkeypatch.setattr(explain, "paid_rates", lambda s, lo, hi: paid)
    explain.explain(Path("/work"), "bybit_linear.BTCUSDT", referee=True)
    return capsys.readouterr().out


def test_the_median_distance_from_the_rate_paid_averages_the_two_middle_payments(monkeypatch, capsys):
    p1, p2 = LO + 8 * 3_600_000, LO + 16 * 3_600_000
    rows = pl.DataFrame({"exchange_ts": [p1 - 30_000, p2 - 30_000], "funding_rate": [1e-3, 1e-3]})
    out = _referee(monkeypatch, capsys, {"ours": rows, "theirs": rows}, {p1: 1e-3 - 1e-4, p2: 1e-3 - 3e-4})
    assert "referee, ours: 2 payments; rate in force off the rate paid by a median 2.0e-04" in out


def test_differences_outside_the_exchange_history_are_not_reported_as_none(monkeypatch, capsys):
    p1 = LO + 8 * 3_600_000
    fund = {"ours": pl.DataFrame({"exchange_ts": [p1 - 30_000], "funding_rate": [1e-3]}),
            "theirs": pl.DataFrame({"exchange_ts": [p1 - 30_000], "funding_rate": [2e-3]})}
    out = _referee(monkeypatch, capsys, fund, {})
    assert "the sources differ at 1 payments, none in the exchange's history: not checked" in out
    assert "referee, ours: no payment of it is in the exchange's history: not checked" in out


def test_a_source_without_funding_data_skips_r5_and_the_rest_still_runs(monkeypatch, capsys):
    ours, theirs = _feats(200), _feats(200, depth_null=range(50, 60))
    fund = {"ours": pl.DataFrame({"exchange_ts": [LO + 1], "funding_rate": [1e-4]}), "theirs": pl.DataFrame()}
    monkeypatch.setattr(explain, "read_feats", lambda w, s: ours if w.name == "ours" else theirs)
    monkeypatch.setattr(explain, "read_perp", lambda w, s, t: fund[w.name])
    explain.explain(Path("/work"), "binance_futures.BTCUSDT")
    out = capsys.readouterr().out
    assert "R5 not checked: no funding data in theirs" in out
    assert "R1 depth: missing in theirs only: 10 minutes" in out
    assert "added after the results" in out                      # the later checks still ran
