"""compare/run.py, fetch_ours.py and incidents.py on made-up files in the layouts they read: the rules
are applied to the right files, our own recording is downloaded into the dataset's layout, and the
incident list shows what the logs say."""
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("crypto_lob_stream.features")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))
import fetch_ours  # noqa: E402
import incidents  # noqa: E402
import run  # noqa: E402

DAY = date(2026, 12, 18)
T0 = datetime(2026, 12, 18, tzinfo=timezone.utc)
MS0 = int(T0.timestamp() * 1000)


def _work(root: Path, series: str, minutes=600, lose_trades=0, liq_shift_ms=0):
    """One source's export and features for one series and day, as run.build leaves them."""
    venue, vid, asset = run._names(series)
    n = minutes
    feats = pl.DataFrame({
        "time": [T0 + timedelta(minutes=i + 1) for i in range(n)],
        "qc_book_valid_frac": [1.0] * n,
        "book_depth_2bps_min": [100.0 + (i * 37) % 91 for i in range(n)],
        "book_spread_bps_last": [0.1] * n, "mid_last": [10_000.0] * n,
        "oi_base": [5_000.0 + (i * 13) % 97 for i in range(n)], "qc_oi_age_s": [3.0] * n,
    }).with_columns(pl.col("time").dt.cast_time_unit("ms"))
    out = root / "features" / series / "2026-12.parquet"
    out.parent.mkdir(parents=True)
    feats.write_parquet(out)
    times = [MS0 + m * 60_000 + j * 1000 for m in range(n) for j in range(1 + (m * 7) % 11)]   # 1-11 a minute
    k = len(times)
    trades = pl.DataFrame({"trade_time": times, "price": [100.0] * k,
                           "quantity": [1.0] * k, "is_buyer_maker": [i % 2 == 0 for i in range(k)],
                           "trade_id": list(range(1, k + 1))})
    trades = trades.filter(pl.col("trade_id") > lose_trades)
    for h, part in trades.with_columns((pl.col("trade_time") // 3_600_000 % 24).alias("_h")).group_by("_h"):
        p = root / "raw" / vid / "trades" / asset / str(DAY) / f"{h[0]:02d}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        part.drop("_h").write_parquet(p)
    if venue in run.PERPS:
        secs = 24 * 3600
        funding = pl.DataFrame({"timestamp_ms": [MS0 + i * 1000 for i in range(secs)],
                                "exchange_ts": [MS0 + i * 1000 for i in range(secs)],
                                "mark_price": [100.0] * secs, "funding_rate": [1e-4] * secs})
        liqs = pl.DataFrame({"timestamp_ms": [MS0 + i * 60_000 for i in range(20)],
                             "exchange_ts": [MS0 + i * 60_000 + liq_shift_ms for i in range(20)],
                             "position": ["long"] * 20, "price": [100.0] * 20, "quantity": [1.0] * 20})
        for table, df in (("funding", funding), ("liquidations", liqs)):
            p = root / "raw" / vid / table / asset / f"{DAY}.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            df.write_parquet(p)


def test_two_copies_of_a_perpetual_agree_closely(tmp_path):
    s = "binance_futures.BTCUSDT"
    _work(tmp_path / "a", s)
    _work(tmp_path / "b", s)
    r = run.compare_series(s, tmp_path / "a", tmp_path / "b", 0.1, DAY, DAY)
    assert r["verdict"] == "agrees closely" and r["minutes_known_both"] == 600
    assert [x["level"] for x in r["rules"]] == ["close"] * 7


def test_each_rule_reads_its_own_files(tmp_path):
    """Lost trades show in R2 only, late liquidations in R7 only."""
    s = "binance_futures.ETHUSDT"
    _work(tmp_path / "a", s)
    _work(tmp_path / "b", s, lose_trades=100, liq_shift_ms=1500)
    r = run.compare_series(s, tmp_path / "a", tmp_path / "b", 0.01, DAY, DAY)
    lv = {x["rule"]: x["level"] for x in r["rules"]}
    assert lv["R2"] == "fail" and lv["R7"] == "sound" and lv["R1"] == lv["R4"] == lv["R5"] == lv["R6"] == "close"
    assert r["verdict"] == "partly"


def test_r2_is_skipped_for_bybit_whose_own_trade_ids_cryptohftdata_doesnt_keep(tmp_path):
    """The rule on trade ids: matched only where both keep the exchange's own id. Lost trades still
    show in R3's counts."""
    s = "bybit_linear.ETHUSDT"
    _work(tmp_path / "a", s)
    _work(tmp_path / "b", s, lose_trades=100)
    r = run.compare_series(s, tmp_path / "a", tmp_path / "b", 0.01, DAY, DAY)
    r2 = r["rules"][1]
    assert r2["rule"] == "R2" and r2["level"] == "skipped" and "INT64" in r2["note"]
    assert r2["values"]["trades_a"] > r2["values"]["trades_b"]


def test_kraken_has_no_perpetual_rules(tmp_path):
    s = "kraken.BTCUSD"
    _work(tmp_path / "a", s)
    _work(tmp_path / "b", s)
    r = run.compare_series(s, tmp_path / "a", tmp_path / "b", 0.1, DAY, DAY)
    assert [x["level"] for x in r["rules"]] == ["close"] * 4 + ["skipped"] * 3
    assert r["verdict"] == "agrees closely"


def test_the_results_hold_numbers_only(tmp_path):
    s = "binance_futures.BTCUSDT"
    _work(tmp_path / "a", s)
    _work(tmp_path / "b", s)
    rep = {"window": "w", "package": "x", "run_at": "t", "series": [run.compare_series(s, tmp_path / "a", tmp_path / "b", 0.1, DAY, DAY)]}
    md = run.markdown(rep)
    assert "agrees closely" in md and "R7" in md
    for r in rep["series"][0]["rules"]:                  # every value a count, a share or a statistic
        assert all(isinstance(v, (int, float)) or v is None for v in r["values"].values())


def test_tick_sizes_come_from_each_exchanges_instrument_list():
    answers = {
        "https://fapi.binance.com/fapi/v1/exchangeInfo": {"symbols": [
            {"symbol": "BTCUSDT", "filters": [{"filterType": "LOT_SIZE", "stepSize": "0.001"},
                                              {"filterType": "PRICE_FILTER", "tickSize": "0.10"}]}]},
        "https://api.bybit.com/v5/market/instruments-info?category=linear&symbol=SOLUSDT":
            {"result": {"list": [{"priceFilter": {"tickSize": "0.010"}}]}},
        "https://api.kraken.com/0/public/AssetPairs?pair=XBTUSD": {"result": {"XXBTZUSD": {"tick_size": "0.1"}}},
    }
    got = run.ticks_from_exchanges(["binance_futures.BTCUSDT", "bybit_linear.SOLUSDT", "kraken.BTCUSD"], answers.__getitem__)
    assert got == {"binance_futures.BTCUSDT": 0.1, "bybit_linear.SOLUSDT": 0.01, "kraken.BTCUSD": 0.1}


# ── fetch_ours ───────────────────────────────────────────────────────────────────────────────────────

def test_the_download_asks_for_every_series_table_and_day():
    paths = fetch_ours.wanted()
    assert len([p for p in paths if p.startswith("coverage/")]) == 9
    assert "depth/kraken/BTC/USD/2026-12-18.parquet" in paths and "liquidations/kraken/BTC/USD/2026-12-18.parquet" not in paths
    assert "liquidations/bybit_linear/SOLUSDT/2026-12-26.parquet" in paths
    assert "depth/binance_futures/ETHUSDT/2026-12-27.parquet" not in paths            # the window ends on the 26th
    assert len(paths) == 9 * (1 + 3 + 3 * 6 * 2 + 3 * 3)


def test_the_download_lands_in_the_datasets_layout_and_skips_what_is_there(tmp_path):
    src = tmp_path / "hub"
    calls = []

    def download(path):
        calls.append(path)
        if "liquidations" in path:
            return None
        f = src / path
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(path)
        return str(f)
    paths = ["depth/kraken/BTC/USD/2026-12-18.parquet", "liquidations/bybit_linear/BTCUSDT/2026-12-18.parquet"]
    out = tmp_path / "ours"
    assert fetch_ours.fetch(out, paths, download) == {"downloaded": 1, "on_disk": 0, "missing": 1}
    assert (out / paths[0]).read_text() == "v2/" + paths[0] and calls[0] == "v2/" + paths[0]
    assert json.loads((out / "missing.json").read_text()) == [paths[1]]
    assert fetch_ours.fetch(out, paths[:1], download)["on_disk"] == 1 and len(calls) == 2


# ── incidents ────────────────────────────────────────────────────────────────────────────────────────

def test_incidents_lists_reconnects_starts_and_outages(tmp_path):
    p = tmp_path / "connections" / "binance_futures" / "ALL" / f"{DAY}.parquet"
    p.parent.mkdir(parents=True)
    pl.DataFrame({"timestamp_ms": [MS0 + 1000, MS0 + 50_400_000, MS0 + 50_424_000],
                  "exchange": ["binance_futures"] * 3, "asset": ["ALL"] * 3, "feed": ["main"] * 3,
                  "event": ["connect", "disconnect", "connect"],
                  "detail": ["wss://x", "24-hour reconnect", "wss://x"]}).write_parquet(p)
    rows = incidents.connections(tmp_path, DAY, DAY)
    assert [r["event"] for r in rows] == ["start (no disconnect before it)", "disconnect", "connect"]
    assert rows[1]["time"] == "2026-12-18 14:00:00" and rows[1]["detail"] == "24-hour reconnect"
    cov = tmp_path / "coverage" / f"{DAY}.csv"
    cov.parent.mkdir()
    cov.write_text("series,table,rows,first_utc,last_utc,available_pct,outages,outage_s,longest_outage_s\n"
                   "depth/binance_futures/BTCUSDT,depth,9,00:00:00,23:59:59,99.909,3,79,50\n"
                   "depth/binance_futures/ETHUSDT,depth,9,00:00:00,23:59:59,100,0,0,0\n"
                   "depth/binance/BTCUSDT,depth,9,00:00:00,23:59:59,99.1,5,99,60\n")
    out = incidents.outages(tmp_path, DAY, DAY)
    found = [r for r in out if "not in the coverage report" not in r["series"]]
    assert found == [{"day": str(DAY), "series": "binance_futures/BTCUSDT", "outages": "3", "outage_s": "79",
                      "longest_outage_s": "50", "available_pct": "99.909"}]            # no spot, no clean series
    absent = sorted(r["series"].split(" ")[0] for r in out if "not in the coverage report" in r["series"])
    assert len(absent) == 7 and "binance_futures/ETHUSDT" not in absent           # ETH was there, with no outage
    assert "| day | series |" in incidents.table(out)


def test_a_day_without_a_coverage_report_is_listed(tmp_path):
    out = incidents.outages(tmp_path, DAY, DAY)
    assert out[0]["series"] == "(no coverage report)"



def test_downloads_run_several_at_once_and_all_finish(tmp_path):
    import threading
    import time
    src = tmp_path / "hub"
    live, peak = [0], [0]
    lock = threading.Lock()

    def download(path):
        with lock:
            live[0] += 1
            peak[0] = max(peak[0], live[0])
        time.sleep(0.05)
        f = src / path
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(path)
        with lock:
            live[0] -= 1
        return str(f)
    paths = [f"depth/binance_futures/BTCUSDT/2026-12-{d}.parquet" for d in range(18, 27)]
    got = fetch_ours.fetch(tmp_path / "ours", paths, download, workers=4)
    assert got == {"downloaded": 9, "on_disk": 0, "missing": 0} and peak[0] == 4
    assert all((tmp_path / "ours" / p).read_text() == "v2/" + p for p in paths)


def test_the_hub_download_uses_a_token_when_one_is_set(tmp_path, monkeypatch):
    import huggingface_hub
    seen = {}
    monkeypatch.setattr(huggingface_hub, "hf_hub_download", lambda *a, **kw: seen.update(kw) or "x")
    fetch_ours._hub_download(tmp_path)("v2/coverage/2026-12-18.csv")
    assert "token" not in seen or seen["token"] is None          # the library's default: HF_TOKEN or a saved login
    assert seen["local_dir"] == tmp_path / ".download"


def test_a_finished_export_is_not_run_again(tmp_path, monkeypatch):
    import crypto_lob_stream.export as ex
    import crypto_lob_stream.features as ft
    runs, feats = [], []
    monkeypatch.setattr(ex, "run_export", lambda *a, **kw: runs.append(a))
    monkeypatch.setattr(ft, "build_features", lambda *a, **kw: feats.append(kw))
    f = tmp_path / "raw" / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet"
    f.parent.mkdir(parents=True)
    f.write_bytes(b"x")
    monkeypatch.setattr(ex, "run_export", lambda raw, work, series, *a, **kw: runs.append(a) or _exported(work, series))
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY, workers=3)
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY, workers=3)
    assert len(runs) == 1 and len(feats) == 2 and feats[0]["workers"] == 3   # features skip their own finished months
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD", "kraken.ETHUSD"], DAY, DAY)
    assert len(runs) == 2                                         # another set of series: exported again



def _exported(work, series=("kraken.BTCUSD",), rows=1):
    p = Path(work) / "raw" / "kraken" / "orderbook" / "BTCUSD" / str(DAY) / "00.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(b"x")
    return [{"series": s, "book_rows": rows} for s in series]


def test_a_source_with_no_book_is_refused_before_anything_is_built(tmp_path, monkeypatch):
    import crypto_lob_stream.export as ex
    runs = []
    monkeypatch.setattr(ex, "run_export", lambda *a, **kw: runs.append(a))
    with pytest.raises(SystemExit, match="no recorded book"):
        run.build(tmp_path / "nothing", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert not runs


def test_an_export_that_wrote_nothing_is_not_marked_done(tmp_path, monkeypatch):
    import crypto_lob_stream.export as ex
    f = tmp_path / "raw" / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet"
    f.parent.mkdir(parents=True)
    f.write_bytes(b"x")
    monkeypatch.setattr(ex, "run_export", lambda raw, work, series, *a, **kw: _exported(work, series, rows=0))
    with pytest.raises(SystemExit, match="found no book for kraken.BTCUSD"):
        run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert not (tmp_path / "work" / "_export_done.json").exists()


def test_the_run_stops_at_once_if_a_source_is_missing(tmp_path, monkeypatch):
    (tmp_path / "ours" / "depth").mkdir(parents=True)
    (tmp_path / "ours" / "depth" / "x.parquet").write_bytes(b"x")
    (tmp_path / "theirs" / "depth").mkdir(parents=True)                 # there, but empty
    monkeypatch.setattr(run, "ticks_from_exchanges", lambda *a: pytest.fail("got as far as the tick sizes"))
    monkeypatch.setattr("sys.argv", ["run.py", "--ours", str(tmp_path / "ours"), "--theirs", str(tmp_path / "theirs"),
                                     "--work", str(tmp_path / "w"), "--out", str(tmp_path / "o")])
    with pytest.raises(SystemExit, match="--theirs"):
        run.main()



def test_the_export_runs_as_many_series_at_once_as_asked(tmp_path, monkeypatch):
    import crypto_lob_stream.export as ex
    import crypto_lob_stream.features as ft
    f = tmp_path / "raw" / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet"
    f.parent.mkdir(parents=True)
    f.write_bytes(b"x")
    seen = []
    monkeypatch.setattr(ex, "run_export", lambda raw, work, series, *a, **kw: seen.append(kw.get("workers")) or _exported(work, series))
    monkeypatch.setattr(ft, "build_features", lambda *a, **kw: None)
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY, export_workers=1)
    assert seen == [1]


def test_a_reconnect_on_one_feed_isnt_read_as_a_start_on_the_other(tmp_path):
    """Binance main and aux disconnect and reconnect in turn: two reconnects, no start."""
    p = tmp_path / "connections" / "binance_futures" / "ALL" / f"{DAY}.parquet"
    p.parent.mkdir(parents=True)
    pl.DataFrame({"timestamp_ms": [MS0 + k * 1000 for k in range(4)], "exchange": ["binance_futures"] * 4,
                  "asset": ["ALL"] * 4, "feed": ["main", "aux", "main", "aux"],
                  "event": ["disconnect", "disconnect", "connect", "connect"], "detail": [""] * 4}).write_parquet(p)
    assert [r["event"] for r in incidents.connections(tmp_path, DAY, DAY)] == ["disconnect", "disconnect", "connect", "connect"]


def _fake_build(monkeypatch):
    import crypto_lob_stream.export as ex
    import crypto_lob_stream.features as ft
    runs = []
    monkeypatch.setattr(ex, "run_export", lambda raw, work, series, *a, **kw: runs.append(1) or _exported(work, series))
    monkeypatch.setattr(ft, "build_features", lambda *a, **kw: None)
    return runs


def _raw_file(root, size=1):
    f = root / "depth" / "kraken" / "BTC" / "USD" / f"{DAY}.parquet"
    f.parent.mkdir(parents=True, exist_ok=True)
    f.write_bytes(b"x" * size)
    return f


def test_a_changed_raw_file_clears_and_rebuilds_the_work_folder(tmp_path, monkeypatch):
    runs = _fake_build(monkeypatch)
    _raw_file(tmp_path / "raw")
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    stale = tmp_path / "work" / "features" / "kraken.BTCUSD" / "2026-12.parquet"
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"old")
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert runs == [1] and stale.exists()                                    # same files: kept
    _raw_file(tmp_path / "raw", size=2)                                       # the recording changed
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert runs == [1, 1] and not stale.exists()                              # exported again, old features gone


def test_a_marker_from_before_fingerprints_is_rebuilt_unless_adopted(tmp_path, monkeypatch):
    """An old marker can't say what it was made from: rebuilt by default; kept only when asked."""
    runs = _fake_build(monkeypatch)
    _raw_file(tmp_path / "raw")
    old = json.dumps({"series": ["kraken.BTCUSD"], "start": str(DAY), "end": str(DAY)})
    (tmp_path / "work").mkdir()
    (tmp_path / "work" / "_export_done.json").write_text(old)
    import crypto_lob_stream
    with pytest.raises(SystemExit, match="can't adopt a build made with other code"):
        run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY, adopt_old_markers="0.0.1")
    assert runs == []                                                      # refused, nothing rebuilt or cleared
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY,
              adopt_old_markers=crypto_lob_stream.__version__)
    assert runs == [] and "inputs" in json.loads((tmp_path / "work" / "_export_done.json").read_text())
    (tmp_path / "work" / "_export_done.json").write_text(old)
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert runs == [1]


def test_a_change_inside_a_large_file_rebuilds(tmp_path, monkeypatch):
    """One byte changed in the middle of a 1 MiB file, same size and modification time: rebuilt."""
    runs = _fake_build(monkeypatch)
    f = _raw_file(tmp_path / "raw", size=1 << 20)
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    st = f.stat()
    data = bytearray(f.read_bytes())
    data[len(data) // 2] ^= 1
    f.write_bytes(bytes(data))
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns))
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert runs == [1, 1]


def test_a_rewritten_file_of_the_same_size_rebuilds(tmp_path, monkeypatch):
    runs = _fake_build(monkeypatch)
    f = _raw_file(tmp_path / "raw")
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    st = f.stat()
    f.write_bytes(b"y")                                                      # same size, other content
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns))                         # even with the old time
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert runs == [1, 1]


@pytest.mark.parametrize("work", ["raw", "raw/inside", ".", "other"])
def test_a_work_folder_overlapping_a_recording_is_refused_before_anything_is_deleted(tmp_path, monkeypatch, work):
    runs = _fake_build(monkeypatch)
    f = _raw_file(tmp_path / "raw")
    other = _raw_file(tmp_path / "other")
    (tmp_path / "raw" / "inside").mkdir()
    with pytest.raises(SystemExit, match="overlaps recording"):
        run.build(tmp_path / "raw", tmp_path / work, ["kraken.BTCUSD"], DAY, DAY, recordings=[tmp_path / "other"])
    assert runs == [] and f.exists() and other.exists()


def test_main_checks_both_work_folders_against_both_recordings(tmp_path, monkeypatch):
    """Building ours must not clear theirs: --work inside --theirs is refused before any build."""
    runs = _fake_build(monkeypatch)
    _raw_file(tmp_path / "ours")
    theirs_file = _raw_file(tmp_path / "theirs")
    monkeypatch.setattr(sys, "argv", ["run", "--ours", str(tmp_path / "ours"), "--theirs", str(tmp_path / "theirs"),
                                      "--work", str(tmp_path / "theirs" / "w"), "--out", str(tmp_path / "out"),
                                      "--ticks", str(tmp_path / "t.json")])
    with pytest.raises(SystemExit, match="overlaps recording"):
        run.main()
    assert runs == [] and theirs_file.exists()


def test_a_half_written_marker_means_not_done(tmp_path, monkeypatch):
    runs = _fake_build(monkeypatch)
    _raw_file(tmp_path / "raw")
    (tmp_path / "work").mkdir()
    (tmp_path / "work" / "_export_done.json").write_text('{"series": ["kra')
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert runs == [1] and json.loads((tmp_path / "work" / "_export_done.json").read_text())["inputs"]


def test_an_old_file_of_another_series_doesnt_make_an_empty_export_look_done(tmp_path, monkeypatch):
    import crypto_lob_stream.export as ex
    _raw_file(tmp_path / "raw")
    other = tmp_path / "work" / "raw" / "binance_futures" / "orderbook" / "BTCUSDT" / str(DAY) / "00.parquet"
    other.parent.mkdir(parents=True)
    other.write_bytes(b"x")
    monkeypatch.setattr(ex, "run_export", lambda raw, work, series, *a, **kw: [{"series": s, "book_rows": 0} for s in series])
    with pytest.raises(SystemExit, match="found no book"):
        run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert not (tmp_path / "work" / "_export_done.json").exists()


def test_a_recording_with_the_day_before_is_built_from_it(tmp_path):
    """A book is rebuilt only from a snapshot: building from the day before means the window's first
    minute is already known. A recording without that day starts at the window, as before."""
    with_day = tmp_path / "ours" / "depth" / "binance_futures" / "BTCUSDT"
    with_day.mkdir(parents=True)
    (with_day / f"{run.START - run.WARMUP}.parquet").write_bytes(b"x")
    without = tmp_path / "theirs" / "depth" / "binance_futures" / "BTCUSDT"
    without.mkdir(parents=True)
    (without / f"{run.START}-010000.parquet").write_bytes(b"x")
    assert run.build_start(tmp_path / "ours") == run.START - run.WARMUP
    assert run.build_start(tmp_path / "theirs") == run.START


def test_main_builds_each_recording_from_its_own_start(tmp_path, monkeypatch):
    starts = {}
    monkeypatch.setattr(run, "build", lambda raw, work, series, start, **kw: starts.__setitem__(work.name, start))
    monkeypatch.setattr(run, "compare_series", lambda *a, **k: {"series": a[0], "verdict": "x", "minutes_known_both": 0,
                        "minutes_known_ours_only_share": 0, "minutes_known_theirs_only_share": 0, "rules": []})
    monkeypatch.setattr(run, "markdown", lambda r: "")
    for name, day in (("ours", f"{run.START - run.WARMUP}"), ("theirs", f"{run.START}-010000")):
        d = tmp_path / name / "depth" / "kraken" / "BTC" / "USD"
        d.mkdir(parents=True)
        (d / f"{day}.parquet").write_bytes(b"x")
    (tmp_path / "t.json").write_text("{}")
    monkeypatch.setattr(sys, "argv", ["run", "--ours", str(tmp_path / "ours"), "--theirs", str(tmp_path / "theirs"),
                                      "--work", str(tmp_path / "w"), "--out", str(tmp_path / "out"),
                                      "--ticks", str(tmp_path / "t.json"), "--series", "kraken.BTCUSD"])
    run.main()
    assert starts == {"ours": run.START - run.WARMUP, "theirs": run.START}


def test_the_fetch_takes_the_warm_up_day_too(tmp_path, monkeypatch):
    """Through the command line, offline: the paths it asks for include the day before the window."""
    import fetch_ours
    asked = []
    monkeypatch.setattr(fetch_ours, "fetch", lambda out, paths, workers=4: asked.extend(paths) or {})
    monkeypatch.setattr(sys, "argv", ["fetch_ours", "--out", str(tmp_path)])
    fetch_ours.main()
    START, WARMUP = fetch_ours.START, fetch_ours.WARMUP
    paths = set(asked)
    assert f"depth/binance_futures/BTCUSDT/{START - WARMUP}.parquet" in paths
    assert f"snapshots/bybit_linear/BTCUSDT/{START - WARMUP}.parquet" in paths


@pytest.mark.parametrize("name", ["2026-12-10.parquet", "2026-12-28-010000.parquet"])
def test_a_file_outside_the_window_the_exporter_may_read_still_counts(tmp_path, monkeypatch, name):
    """A snapshot from before the window, or the first flush after it, can be read by the exporter:
    changing one rebuilds."""
    runs = _fake_build(monkeypatch)
    _raw_file(tmp_path / "raw")
    other = tmp_path / "raw" / "depth" / "kraken" / "BTC" / "USD" / name
    other.write_bytes(b"a")
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    other.write_bytes(b"b")
    run.build(tmp_path / "raw", tmp_path / "work", ["kraken.BTCUSD"], DAY, DAY)
    assert runs == [1, 1]
