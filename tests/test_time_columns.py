"""compare/time_columns.py lists their time columns and how far each is from the receive time."""
import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import time_columns  # noqa: E402


def test_each_time_column_is_named_with_its_fill_and_its_offset_from_receive_time():
    recv = [1_766_145_600_000_000 + 1000 * i for i in range(100)]          # in us
    df = pl.DataFrame({"received_time": recv,
                       "event_time": [r // 1000 - 30 for r in recv],           # in ms, 30 ms before
                       "transaction_time": [None] * 100, "price": [1.0] * 100}, schema_overrides={"transaction_time": pl.Int64})
    lines = time_columns.describe(df)
    assert any("event_time" in x and "median -30, p95 -30 ms" in x and "100.0%" in x for x in lines)
    assert any("transaction_time" in x and "filled in 0.0%" in x for x in lines)
    assert not any("price" in x for x in lines)
