"""CryptoHFTData's files -> our raw tables (compare/to_raw.py), and the downloader
(compare/cryptohftdata.py), on made-up files in their documented format."""
import io
import json
import sys
from datetime import date

import polars as pl
import pytest
from conftest import OPS

sys.path.insert(0, str(OPS / "compare"))
import cryptohftdata as chd   # noqa: E402
import to_raw                 # noqa: E402

DAY = date(2026, 12, 18)
NS = 1_797_552_000_000_000_000          # 18 Dec 2026 00:00 UTC in ns
MS = NS // 1_000_000


def _hour(root, exchange, kind, symbol, rows, hour=0):
    p = root / exchange / kind / symbol / DAY.isoformat() / f"{hour:02d}.parquet"
    p.parent.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows).write_parquet(p)
    return p


def _book_rows(n_bid, n_ask, t_ns, etype="snapshot", final=100, prev=None, first=None, t_ex=None):
    rows = []
    for i in range(n_bid):
        rows.append(("bid", f"{100 - i * 0.1:.1f}", "1.0"))
    for i in range(n_ask):
        rows.append(("ask", f"{100.1 + i * 0.1:.1f}", "2.0"))
    return [{"received_time": t_ns, "event_time": t_ex or t_ns // 1_000_000, "event_type": etype, "side": s,
             "price": p, "quantity": q, "first_update_id": first if first is not None else final,
             "final_update_id": final, "prev_final_update_id": prev} for s, p, q in rows]


def _concat(*parts):
    return [r for part in parts for r in part]


# ── the order book ────────────────────────────────────────────────────────────────

def test_binance_futures_ids_are_kept_as_our_recorder_keeps_them(tmp_path):
    src, out = tmp_path / "chd", tmp_path / "raw"
    _hour(src, "binance_futures", "orderbook", "BTCUSDT",
          _concat(_book_rows(3, 3, NS, final=1000),
                  _book_rows(1, 1, NS + 1_000_000, "update", final=1010, prev=1000, first=1005)))
    to_raw.convert(src, out, DAY, DAY, {"binance_futures": "binance_futures"})
    depth = _read_hours(out / "depth" / "binance_futures" / "BTCUSDT")
    snaps = _read_hours(out / "snapshots" / "binance_futures" / "BTCUSDT")
    assert set(depth["first_update_id"]) == {1000} and set(depth["last_update_id"]) == {1010}   # pu, u
    assert set(snaps["last_update_id"]) == {1000} and snaps.height == 6
    assert depth["timestamp_ms"][0] == MS + 1 and depth["price"].dtype == pl.Float64             # ns -> ms, text -> float


def test_kraken_snapshots_are_cut_to_the_best_100_levels_a_side(tmp_path):
    src, out = tmp_path / "chd", tmp_path / "raw"
    _hour(src, "kraken_spot", "orderbook", "BTCUSD",
          _concat(_book_rows(1000, 1000, NS), _book_rows(1, 0, NS + 5_000_000, "update")))
    rep = to_raw.convert(src, out, DAY, DAY, {"kraken": "kraken_spot"})
    snaps = _read_hours(out / "snapshots" / "kraken" / "BTC" / "USD")
    bids, asks = snaps.filter(pl.col("side") == "bid"), snaps.filter(pl.col("side") == "ask")
    assert bids.height == 100 and asks.height == 100
    assert bids["price"].min() == pytest.approx(100 - 99 * 0.1)          # the best 100 bids: the highest
    assert asks["price"].max() == pytest.approx(100.1 + 99 * 0.1)        # the best 100 asks: the lowest
    assert rep[0]["snapshot_levels_cut"] == 1800
    depth = _read_hours(out / "depth" / "kraken" / "BTC" / "USD")
    assert depth.height == 1                                             # updates are left to the export


def test_bybit_top_of_book_snapshots_are_dropped_and_counted(tmp_path):
    src, out = tmp_path / "chd", tmp_path / "raw"
    _hour(src, "bybit", "orderbook", "BTCUSDT",
          _concat(_book_rows(50, 50, NS, final=7), _book_rows(1, 2, NS + 9_000_000, final=8)))
    rep = to_raw.convert(src, out, DAY, DAY, {"bybit_linear": "bybit"})
    snaps = _read_hours(out / "snapshots" / "bybit_linear" / "BTCUSDT")
    assert snaps.height == 100 and set(snaps["last_update_id"]) == {7}
    assert rep[0]["small_snapshots_dropped"] == 1


def test_the_export_reads_the_converted_book_like_ours(tmp_path):
    """End to end: the package's own export takes the converted files, with Binance futures'
    first id = pu + 1, exactly as for our recording."""
    from crypto_lob_stream.export import export_series
    src, raw, dest = tmp_path / "chd", tmp_path / "raw", tmp_path / "export"
    _hour(src, "binance_futures", "orderbook", "BTCUSDT",
          _concat(_book_rows(3, 3, NS, final=1000),
                  _book_rows(1, 1, NS + 1_000_000, "update", final=1010, prev=1000, first=1005)))
    _hour(src, "binance_futures", "trades", "BTCUSDT",
          [{"received_time": NS + 2_000_000, "trade_time": MS + 2, "price": "100.0", "quantity": "0.5",
            "is_buyer_maker": False, "trade_id": "42"}])
    to_raw.convert(src, raw, DAY, DAY, {"binance_futures": "binance_futures"})
    export_series(raw, dest, "binance_futures.BTCUSDT", DAY, DAY)
    ob = pl.read_parquet(dest / "raw" / "binance_futures" / "orderbook" / "BTCUSDT" / f"{DAY}" / "00.parquet")
    upd = ob.filter(pl.col("event_type") == "update")
    assert set(upd["first_update_id"]) == {1001} and set(upd["final_update_id"]) == {1010}
    tr = pl.read_parquet(dest / "raw" / "binance_futures" / "trades" / "BTCUSDT" / f"{DAY}" / "00.parquet")
    assert tr["trade_id"].to_list() == [42]


# ── trades, funding, open interest, liquidations ─────────────────────────────────────

def test_bybit_trade_ids_are_hashed_as_our_recorder_hashes_them(tmp_path):
    from crypto_lob_stream.exchanges import BybitExchange
    uuid = "8f2b2c8e-1c55-5a3b-9d37-0c1e5f0a2b11"
    df = pl.DataFrame([{"received_time": NS, "trade_time": MS, "price": "1", "quantity": "1",
                        "is_buyer_maker": True, "trade_id": uuid}])
    out = to_raw.trades("bybit_linear", df, "bybit_linear", "BTCUSDT")
    assert out["trade_id"][0] == BybitExchange._trade_id(uuid)
    assert out["exchange_ts"][0] == MS and out["buyer_maker"][0] is True


@pytest.mark.parametrize("venue", ["binance_futures", "bybit_linear"])
def test_liquidations_end_up_labelled_by_the_position_closed(venue):
    """Their 'BUY' closes a short. After our export (which reads each venue's side as our recorder
    writes it), both recordings say 'short'."""
    from crypto_lob_stream.export import perp_rows
    df = pl.DataFrame([{"received_time": NS, "event_time": MS, "side": "BUY", "price": "100", "quantity": "2"},
                       {"received_time": NS + 1, "event_time": MS, "side": "SELL", "price": "100", "quantity": "3"}])
    ours = to_raw.liquidations(venue, df, venue, "BTCUSDT")
    labelled = perp_rows(venue, "liquidations", ours)
    assert labelled["position"].to_list() == ["short", "long"]


def test_funding_and_open_interest_take_the_exchange_times():
    mark = pl.DataFrame([{"received_time": NS, "event_time": MS - 5, "mark_price": "100.5",
                          "funding_rate": "0.0001", "next_funding_time": MS + 8 * 3_600_000}])
    f = to_raw.funding(mark, "binance_futures", "BTCUSDT")
    assert f.row(0, named=True) | {} == {"timestamp_ms": MS, "exchange_ts": MS - 5, "exchange": "binance_futures",
                                         "asset": "BTCUSDT", "mark_price": 100.5, "funding_rate": 0.0001,
                                         "next_funding_ms": MS + 8 * 3_600_000}
    oi = pl.DataFrame([{"received_time": NS, "timestamp": MS - 3000, "symbol": "BTCUSDT",
                        "sum_open_interest": "75000.5", "sum_open_interest_value": "7.5e9"}])
    o = to_raw.open_interest(oi, "binance_futures", "BTCUSDT")
    assert o["exchange_ts"][0] == MS - 3000 and o["open_interest"][0] == 75000.5


@pytest.mark.parametrize("value,ms", [(MS * 1_000_000, MS), (MS * 1000, MS), (MS, MS), (MS // 1000, MS // 1000 * 1000)])
def test_every_time_unit_becomes_milliseconds(value, ms):
    assert pl.DataFrame({"t": [value]}).select(to_raw.to_ms("t"))["t"][0] == ms


# ── the downloader ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("name,quote,ok", [("BTCUSDT", "USDT", True), ("BTC/USD", "USD", True), ("XBT/USD", "USD", True),
                                           ("btc-usd", "USD", True), ("BTCUSDC", "USDT", False), ("BTCUSDT", "USD", False)])
def test_symbols_are_matched_however_the_venue_writes_them(name, quote, ok):
    assert (chd.pick_symbol([name], "BTC", quote) == name) is ok


def test_two_symbols_for_one_market_stop_the_run():
    with pytest.raises(SystemExit):
        chd.pick_symbol(["BTC/USD", "XBTUSD"], "BTC", "USD")


class _FakeSession:
    """Answers like the API: a symbols list, files for some hours, 404 for others."""
    def __init__(self, symbols, files):
        self.symbols, self.files, self.asked = symbols, files, []

    def get(self, url, params, timeout):
        self.asked.append(params)
        r = type("R", (), {})()
        if url.endswith("/v1/symbols"):
            r.status_code, r.content = 200, json.dumps({"symbols": self.symbols.get((params["exchange"], params["data_type"]), [])}).encode()
        elif params["file"] in self.files:
            r.status_code, r.content = 200, self.files[params["file"]]
        else:
            r.status_code, r.content = 404, b""
        return r


def _parquet_bytes():
    buf = io.BytesIO()
    pl.DataFrame({"x": [1]}).write_parquet(buf)
    return buf.getvalue()


def test_a_missing_symbol_stops_the_run_before_any_download(tmp_path, monkeypatch):
    monkeypatch.setattr(chd, "VENUES", {"kraken": ("kraken_spot", ("orderbook",))})
    s = _FakeSession({("kraken_spot", "orderbook"): ["BTC/USD", "ETH/USD"]}, {})       # no SOL
    with pytest.raises(SystemExit, match="no orderbook for SOLUSD"):
        chd.download(chd.Client("k", s), tmp_path, DAY, DAY)
    assert not any("file" in p for p in s.asked)


def test_downloads_are_saved_and_missing_hours_listed_but_not_missing_liquidations(tmp_path, monkeypatch):
    monkeypatch.setattr(chd, "VENUES", {"bybit_linear": ("bybit", ("trades", "liquidations"))})
    monkeypatch.setattr(chd, "ASSETS", ("BTC",))
    files = {f"bybit/{DAY}/{h:02d}/BTCUSDT_trades.parquet": _parquet_bytes() for h in range(23)}   # hour 23 missing
    s = _FakeSession({("bybit", "trades"): ["BTCUSDT"], ("bybit", "liquidations"): ["BTCUSDT"]}, files)
    counts = chd.download(chd.Client("k", s), tmp_path, DAY, DAY)
    assert counts["saved"] == 23
    missing = (tmp_path / "missing.csv").read_text().splitlines()
    assert missing[1:] == [f"bybit,trades,BTCUSDT,{DAY},23"]               # liquidation hours with none aren't gaps
    assert counts["missing"] == len(missing) - 1 == 1 and counts["hours_without_liquidations"] == 24
    assert (tmp_path / "bybit" / "trades" / "BTCUSDT" / f"{DAY}" / "00.parquet").exists()
    again = chd.download(chd.Client("k", s), tmp_path, DAY, DAY)
    assert again["saved"] == 0 and again["on_disk"] == 23                    # re-running skips what is there


def test_a_truncated_file_is_refused():
    with pytest.raises(ValueError):
        chd.unwrap(_parquet_bytes()[:-10])


def test_the_key_comes_from_the_environment_only(monkeypatch, tmp_path):
    monkeypatch.delenv(chd.ENV_KEY, raising=False)
    monkeypatch.setattr(sys, "argv", ["cryptohftdata.py", "--out", str(tmp_path)])
    with pytest.raises(SystemExit, match="CRYPTOHFTDATA_API_KEY"):
        chd.main()


@pytest.mark.parametrize("status", [401, 403])
def test_a_refused_key_stops_at_once_without_retrying(status, monkeypatch):
    """Retrying a refused key only waits: it stops on the first answer, and the message holds no key."""
    sleeps = []
    monkeypatch.setattr(chd.time, "sleep", sleeps.append)

    class Refuses:
        calls = 0

        def get(self, url, params, timeout):
            Refuses.calls += 1
            r = type("R", (), {})()
            r.status_code, r.content = status, b""
            return r
    with pytest.raises(SystemExit) as e:
        chd.Client("secret-key-123", Refuses()).file("bybit", "trades", "BTCUSDT", DAY, 0)
    assert Refuses.calls == 1 and sleeps == []
    assert "refused the key" in str(e.value) and "secret-key-123" not in str(e.value)


def test_a_rerun_skips_days_already_converted_and_redoes_unfinished_ones(tmp_path, monkeypatch):
    src, out = tmp_path / "chd", tmp_path / "raw"
    _hour(src, "binance_futures", "orderbook", "BTCUSDT", _book_rows(3, 3, NS, final=1000))
    v = {"binance_futures": "binance_futures"}
    to_raw.convert(src, out, DAY, DAY, v)
    depth = to_raw.hour_file(out, "snapshots", "binance_futures", "BTCUSDT", DAY, 0)
    assert depth.exists() and not list(out.rglob("*.part"))
    calls = []
    monkeypatch.setattr(to_raw, "read_hours", lambda *a: calls.append(a) or pl.DataFrame())
    assert to_raw.convert(src, out, DAY, DAY, v)[0]["skipped"] == "converted before" and not calls
    (out / "_done" / "binance_futures" / "BTCUSDT" / f"{DAY}").unlink()      # as if stopped before the end
    to_raw.convert(src, out, DAY, DAY, v)
    assert calls                                                              # done again



def _read_hours(folder):
    """The converter writes one flush file per hour: all of them, in time order."""
    return pl.concat([pl.read_parquet(f) for f in sorted(folder.glob("*.parquet"))], how="diagonal_relaxed")


def test_each_hour_is_written_as_a_flush_file_the_export_finds(tmp_path):
    """Two hours of book: two files, named for the end of each hour, and the package's export reads
    every row back from them."""
    from datetime import datetime, timezone
    from crypto_lob_stream.export import _files_for, _index
    src, out = tmp_path / "chd", tmp_path / "raw"
    _hour(src, "binance_futures", "orderbook", "BTCUSDT", _book_rows(3, 3, NS, "update", final=1000, prev=999))
    _hour(src, "binance_futures", "orderbook", "BTCUSDT",
          _book_rows(3, 3, NS + 3_600 * 10**9, "update", final=2000, prev=1999), hour=1)
    to_raw.convert(src, out, DAY, DAY, {"binance_futures": "binance_futures"})
    folder = out / "depth" / "binance_futures" / "BTCUSDT"
    assert sorted(f.name for f in folder.glob("*.parquet")) == [f"{DAY}-010000.parquet", f"{DAY}-020000.parquet"]
    idx = _index(folder)
    for h in (0, 1):
        assert folder / f"{DAY}-0{h + 1}0000.parquet" in _files_for(idx, datetime(2026, 12, 18, h, tzinfo=timezone.utc), 1)
    assert _read_hours(folder).height == 12                    # every row of both hours


def test_the_converter_never_reads_more_than_an_hour_at_once(tmp_path, monkeypatch):
    """A day of a busy book doesn't fit in a laptop's memory: every read asks for one hour."""
    src, out = tmp_path / "chd", tmp_path / "raw"
    _hour(src, "binance_futures", "orderbook", "BTCUSDT", _book_rows(3, 3, NS, "update", final=1000, prev=999))
    real, asked = to_raw.read_hours, []
    monkeypatch.setattr(to_raw, "read_hours", lambda *a: asked.append(a[5] if len(a) > 5 else None) or real(*a))
    to_raw.convert(src, out, DAY, DAY, {"binance_futures": "binance_futures"})
    assert asked and None not in asked and sorted(set(asked)) == list(range(24))


def test_an_hour_downloaded_later_gets_the_day_converted_again(tmp_path):
    """Hour 01 was a 404 at first and the day was converted without it; once it arrives, the rerun
    converts the day again. An older marker with no file list is taken as is."""
    src, out = tmp_path / "chd", tmp_path / "raw"
    v = {"binance_futures": "binance_futures"}
    _hour(src, "binance_futures", "orderbook", "BTCUSDT", _book_rows(3, 3, NS, "update", final=1000, prev=999))
    to_raw.convert(src, out, DAY, DAY, v)
    assert to_raw.convert(src, out, DAY, DAY, v)[0].get("skipped")
    _hour(src, "binance_futures", "orderbook", "BTCUSDT",
          _book_rows(3, 3, NS + 3_600 * 10**9, "update", final=2000, prev=1999), hour=1)
    again = to_raw.convert(src, out, DAY, DAY, v)[0]
    assert again.get("redone") and again["depth_out"] == 12
    done = out / "_done" / "binance_futures" / "BTCUSDT" / f"{DAY}"
    done.write_text("")                                                        # a marker from before
    assert to_raw.convert(src, out, DAY, DAY, v, adopt_old_markers=True)[0].get("skipped") and done.read_text()
    done.write_text("")
    assert to_raw.convert(src, out, DAY, DAY, v)[0].get("redone") == "marker from an earlier version"


def test_a_redo_that_stops_midway_isnt_left_marked_done(tmp_path, monkeypatch):
    """The old marker goes before the first hour is rewritten: if the redo crashes and the files are
    put back as they were, the next run still converts the day rather than trusting half of it."""
    src, out = tmp_path / "chd", tmp_path / "raw"
    v = {"binance_futures": "binance_futures"}
    _hour(src, "binance_futures", "orderbook", "BTCUSDT", _book_rows(3, 3, NS, "update", final=1000, prev=999))
    to_raw.convert(src, out, DAY, DAY, v)
    done = out / "_done" / "binance_futures" / "BTCUSDT" / f"{DAY}"
    _hour(src, "binance_futures", "orderbook", "BTCUSDT",
          _book_rows(3, 3, NS + 3_600 * 10**9, "update", final=2000, prev=1999), hour=1)
    real = to_raw.book
    calls = []
    def crash(*a, **k):
        calls.append(1)
        if len(calls) == 2:
            raise RuntimeError("killed")
        return real(*a, **k)
    monkeypatch.setattr(to_raw, "book", crash)
    with pytest.raises(RuntimeError):
        to_raw.convert(src, out, DAY, DAY, v)
    assert not done.exists()


def test_a_time_column_that_copies_the_receive_time_is_not_taken_for_the_exchanges():
    """Their Kraken files: event_time is their receive time in every row, Kraken's own time is in
    transaction_time. Found 1 Jan 2027: taking event_time photographed their books on their clock."""
    recv = [1_766_145_600_000_000_000 + 1_000_000 * i for i in range(5)]            # ns
    df = pl.DataFrame({"received_time": recv, "event_time": [r // 1_000_000 for r in recv],
                       "transaction_time": [r // 1_000_000 - 27 for r in recv]})
    assert to_raw.exchange_time(df) == "transaction_time"
    df = df.with_columns(pl.col("event_time") - 5)           # a real exchange time: still the first choice
    assert to_raw.exchange_time(df) == "event_time"
    only = pl.DataFrame({"received_time": recv, "event_time": [r // 1_000_000 for r in recv]})
    assert to_raw.exchange_time(only) == "received_time"     # nothing better: the receive time, as before
