"""compare/by_day.py: R1 for each day, with the recorder that day began on."""
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import by_day  # noqa: E402

D1, D2 = date(2026, 12, 19), date(2026, 12, 20)


def _day(d, depth):
    t0 = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
    return [{"time": t0 + timedelta(minutes=i + 1), "qc_book_valid_frac": 1.0, "book_depth_2bps_min": depth(i)}
            for i in range(120)]


def test_each_day_gets_its_own_r1_and_its_recorder(monkeypatch, capsys):
    ours = pl.DataFrame(_day(D1, lambda i: float(i + 1)) + _day(D2, lambda i: float(i + 1)))
    theirs = pl.DataFrame(_day(D1, lambda i: float(i + 1)) + _day(D2, lambda i: float((i * 37) % 120 + 1)))
    monkeypatch.setattr(by_day, "START", D1)
    monkeypatch.setattr(by_day, "END", D2)
    monkeypatch.setattr(by_day, "read_feats", lambda w, s: ours if w.name == "ours" else theirs)
    monkeypatch.setattr("sys.argv", ["by_day.py", "--work", "/w", "--series", "bybit_linear.ETHUSDT"])
    by_day.main()
    lines = [x for x in capsys.readouterr().out.splitlines() if x.startswith("  2026")]
    assert len(lines) == 2
    assert lines[0].startswith("  2026-12-19 (0.12.x, then 0.13.0") and "R1 close" in lines[0] and "spearman 1.0" in lines[0]
    assert lines[1].startswith("  2026-12-20 (0.13.0)") and "R1 close" not in lines[1]


def test_the_recorder_of_a_day():
    assert by_day.recorder_on(date(2026, 12, 18)) == "0.12.x"
    assert by_day.recorder_on(date(2026, 12, 21)) == "0.13.0"
    assert by_day.recorder_on(date(2026, 12, 26)) == "0.14.1"
