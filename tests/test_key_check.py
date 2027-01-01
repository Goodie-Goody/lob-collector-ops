"""compare/key_check.py finds which part of raw_diff's row key doesn't line up."""
import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import key_check


def _rows(n, shift=0, lag=20):
    return pl.DataFrame({"exchange_ts": [1000 + 10 * i + shift for i in range(n)],
                         "side": ["bid"] * n, "price": [100.0 + i for i in range(n)], "quantity": [1.0] * n}
                        ).with_columns((pl.col("exchange_ts") + lag).alias("timestamp_ms"))


def test_a_shifted_exchange_time_shows_as_the_part_that_fails():
    ours, theirs = _rows(50), _rows(50, shift=7)
    assert key_check.matched(ours, theirs, key_check.PARTS) == 0
    assert key_check.matched(ours, theirs, ["side", "price", "quantity"]) == 50
    dt = key_check.time_offsets(ours, theirs)
    assert dt.len() == 50 and dt.median() == 7


def test_identical_rows_match_whole_and_offsets_are_zero():
    ours = _rows(20)
    assert key_check.matched(ours, ours.clone(), key_check.PARTS) == 20
    assert (key_check.time_offsets(ours, ours.clone()) == 0).all()


def test_repeated_rows_are_counted_with_repeats_and_left_out_of_the_offsets():
    ours = pl.concat([_rows(3), _rows(1)])                 # the first row twice
    theirs = _rows(3)
    assert key_check.matched(ours, theirs, key_check.PARTS) == 3
    assert key_check.time_offsets(ours, theirs).len() == 2  # the repeated (side, price, size) is left out


def test_rows_of_the_same_message_are_paired_by_update_id():
    # one price level changing to the same size in ten messages: only the update id pairs them
    ours = _rows(10).with_columns(pl.lit(100.0).alias("price"), pl.Series("last_update_id", range(10)))
    theirs = ours.with_columns(pl.col("exchange_ts") - 30)
    dt = key_check.same_message_offsets(ours, theirs)
    assert dt.len() == 10 and (dt == -30).all()
    assert key_check.same_message_offsets(_rows(5), _rows(5)).is_empty()     # no ids: not tested
