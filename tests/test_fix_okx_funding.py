"""The one tool that changes data that is already published."""
import hashlib
import shutil
import sys
import types

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import OPS

sys.path.insert(0, str(OPS / "tools"))
from fix_okx_funding import H8, corrected, main, new_manifest, wrong_lists  # noqa: E402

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


def test_a_file_must_match_both_lists():
    p = "v2/funding/okx_swap/X/2026-10-20.parquet"
    good = (f"path,bytes,rows,sha256\r\n{p},1,1,aa\r\n", f"aa  {p}\n")
    assert wrong_lists({p: "aa"}, {"2026-10-20": good}) == []
    assert wrong_lists({p: "bb"}, {"2026-10-20": good}) == [p]
    assert wrong_lists({p: "aa"}, {"2026-10-20": (good[0], "")}) == [p]


def test_the_whole_run_then_again(tmp_path, monkeypatch, capsys):
    """Dry run, publish, a failed check, and a second run that checks again."""
    hub, name = tmp_path / "hub", "v2/funding/okx_swap/BTC-USDT-SWAP/2026-10-20.parquet"
    (hub / name).parent.mkdir(parents=True)
    (hub / "v2/manifests").mkdir()
    pq.write_table(table((S - 900, S + H8)), hub / name)
    sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()  # noqa: E731
    lists = [hub / f"v2/manifests/2026-10-20.{e}" for e in ("csv", "sha256")]
    lists[0].write_text(f"path,bytes,rows,sha256\n{name},1,1,{sha(hub / name)}\n")
    lists[1].write_text(f"{sha(hub / name)}  {name}\n")
    version = ["v1"]

    class Api:
        def __init__(self, token):
            pass

        def dataset_info(self, repo):
            return types.SimpleNamespace(sha=version[0])

        def list_repo_tree(self, repo, folder, recursive, revision, repo_type):
            return [types.SimpleNamespace(path=p.relative_to(hub).as_posix(), lfs=types.SimpleNamespace(sha256=sha(p)))
                    for p in (hub / folder).rglob("*.parquet")]

        def upload_folder(self, folder_path, allow_patterns, parent_commit, **_):
            assert parent_commit == version[0]
            for p in allow_patterns:
                shutil.copy(f"{folder_path}/{p}", hub / p)
            version[0] = "v2"

    def download(repo, path, repo_type, revision, local_dir, token):
        dest = local_dir / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        return shutil.copy(hub / path, dest)

    monkeypatch.setitem(sys.modules, "huggingface_hub", types.SimpleNamespace(HfApi=Api, hf_hub_download=download))
    monkeypatch.setitem(sys.modules, "upload_daily", types.SimpleNamespace(
        token=lambda: "x", _sha256=sha))

    def run(*args):
        monkeypatch.setattr(sys, "argv", ["fix", *args])
        main()
        return capsys.readouterr().out

    assert "1 to correct" in run() and version == ["v1"]
    assert "Checked: all 1 files" in run("--publish")
    assert times(pq.read_table(hub / name)) == [S]
    good = lists[1].read_text()
    lists[1].write_text("")
    with pytest.raises(SystemExit):
        run("--publish")
    lists[1].write_text(good)
    assert "right already" in run()
