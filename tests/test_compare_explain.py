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
                          "book_spread_bps_last": 2.0 if i in spread_wide else 1.0, "mid_last": 100.0}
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
