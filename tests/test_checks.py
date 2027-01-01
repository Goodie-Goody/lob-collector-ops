"""compare/checks.py: message cadence, Binance id chains, and trades matched without ids."""
import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))

import checks  # noqa: E402


def _depth(ids, rows_each=3, ms=100, start=1_000_000):
    """Messages `ids` (u), each `rows_each` rows, `ms` apart; pu is the id before in the list."""
    out = []
    for i, u in enumerate(ids):
        for k in range(rows_each):
            out.append({"exchange_ts": start + i * ms, "side": "bid", "price": 100.0 + k, "quantity": 1.0,
                        "timestamp_ms": start + i * ms + 5, "first_update_id": ids[i - 1] if i else u - 1,
                        "last_update_id": u})
    return pl.DataFrame(out)


def test_cadence_counts_messages_not_rows():
    c = checks.cadence(_depth(list(range(10, 110)), rows_each=4, ms=100))
    assert c["messages"] == 100 and round(c["per_second"]) == 10 and c["rows_median"] == 4
    assert c["ms_between_median"] == 100


def test_a_chain_break_is_counted():
    d = _depth([10, 20, 30, 40])
    assert checks.chain(d) == {"messages": 4, "linked": 3, "share": 1.0}
    broken = d.with_columns(pl.when(pl.col("last_update_id") == 30).then(25).otherwise(pl.col("first_update_id"))
                            .alias("first_update_id"))
    assert checks.chain(broken)["linked"] == 2                     # ids skipped: a gap
    repeated = d.with_columns(pl.when(pl.col("last_update_id") == 30).then(15).otherwise(pl.col("first_update_id"))
                              .alias("first_update_id"))
    assert checks.chain(repeated)["linked"] == 2                   # ids going back: not a link either


def test_trades_match_on_time_price_size_and_side_with_repeats():
    t = pl.DataFrame({"trade_time": [1, 1, 2, 3], "price": [5.0, 5.0, 6.0, 7.0], "quantity": [1.0, 1.0, 2.0, 3.0],
                      "is_buyer_maker": [True, True, False, True]})
    other = pl.concat([t.head(3), t.tail(1).with_columns(pl.lit(False).alias("is_buyer_maker"))])
    c = checks.trades_match(t, other)
    assert c["both"] == 3 and c["share_ours"] == 0.75               # the last trade, the other side: not matched


def test_an_hour_with_no_book_is_reported_not_a_crash(monkeypatch, capsys):
    empty = pl.DataFrame(schema={"exchange_ts": pl.Int64, "side": pl.String,
                                                          "price": pl.Float64, "quantity": pl.Float64,
                                                          "timestamp_ms": pl.Int64, "first_update_id": pl.Int64,
                                                          "last_update_id": pl.Int64})
    assert checks.cadence(empty)["per_second"] is None
    assert checks.chain(_depth([10]))["share"] is None
    monkeypatch.setattr(checks, "hour_rows", lambda root, s, day, hour: empty)
    monkeypatch.setattr("sys.argv", ["checks.py", "cadence", "--ours", "/o", "--theirs", "/t",
                                     "--series", "binance_futures.BTCUSDT", "bybit_linear.ETHUSDT"])
    checks.main()
    out = capsys.readouterr().out
    assert out.count("too few to time") == 4                       # both recordings, both series
    import key_check
    monkeypatch.setattr(key_check, "hour_rows", lambda root, s, day, hour: empty if "o" == root.name else _depth([1, 2]))
    key_check.report(Path("/o"), Path("/t"), "binance_futures.BTCUSDT", __import__("datetime").date(2026, 12, 19), 12)
    assert "not checked: ours has no book rows" in capsys.readouterr().out
