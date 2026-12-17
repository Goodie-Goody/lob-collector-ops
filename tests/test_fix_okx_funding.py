"""The one tool that changes data that is already published."""
import hashlib
import sys

import pyarrow as pa
import pytest
from conftest import OPS

sys.path.insert(0, str(OPS / "tools"))
from fix_okx_funding import H8, corrected, new_manifest  # noqa: E402

S = 62240 * H8          # a settlement: 20 Oct 2026 16:00 UTC


def table(*rows):
    return pa.table({"timestamp_ms": pa.array([t for t, _ in rows], pa.int64()), "funding_rate": [0.0001] * len(rows),
                     "next_funding_ms": pa.array([n for _, n in rows], pa.int64())})


def times(t):
    return t["next_funding_ms"].to_pylist()


def test_old_rows_move_back_one_settlement():
    # the real row of 20 Oct 11:23 UTC, one just before and one just after the settlement
    fixed, n = corrected(table((1792495385390, S + H8), (S - 1, S + H8), (S + 60_000, S + 2 * H8)))
    assert times(fixed) == [S, S, S + H8] and n == 3


def test_running_it_again_changes_nothing():
    fixed, _ = corrected(table((S - 5, S + H8), (S + 5, S + 2 * H8)))
    again, n = corrected(fixed)
    assert n == 0 and again == fixed


def test_day_of_the_upgrade_keeps_the_new_rows():
    fixed, n = corrected(table((S - 900, S + H8), (S - 800, S + H8), (S - 100, S), (S + 100, S + H8)))
    assert times(fixed) == [S, S, S, S + H8] and n == 2


def test_empty_times_stay_empty():
    assert times(corrected(table((S - 900, S + H8), (S - 800, None)))[0]) == [S, None]


@pytest.mark.parametrize("ahead", [3 * H8, H8 + H8 // 2], ids=["two settlements late", "not every 8 hours"])
def test_refuses_what_it_does_not_understand(ahead):
    with pytest.raises(ValueError):
        corrected(table((S - 10, S + ahead)))


def test_checksum_list_changes_only_the_corrected_file():
    sha = hashlib.sha256(b"new").hexdigest()
    old = "path,bytes,rows,sha256\r\nv2/a.parquet,1,2,aa\r\nv2/b.parquet,3,4,bb\r\n"
    text, sums = new_manifest(old, {"v2/b.parquet": (9, 4, sha)})
    assert text == f"path,bytes,rows,sha256\r\nv2/a.parquet,1,2,aa\r\nv2/b.parquet,9,4,{sha}\r\n"
    assert sums == f"aa  v2/a.parquet\n{sha}  v2/b.parquet\n"
    with pytest.raises(ValueError):
        new_manifest(old, {"v2/c.parquet": (1, 1, "cc")})
