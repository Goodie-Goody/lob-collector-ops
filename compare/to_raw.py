#!/usr/bin/env python3
"""Turn CryptoHFTData's hourly files into crypto-lob-stream's raw tables, so both recordings go
through the same export and feature build (docs/SECOND_RECORDING.md, "How").

    compare/to_raw.py --cryptohftdata ~/second-recording/cryptohftdata --out ~/second-recording/theirs-raw

Writes {out}/{table}/{venue}/{symbol folder}/{YYYY-MM-DD}.parquet, the layout of our dataset, for
depth, snapshots, trades, funding, open_interest and liquidations. Each table gets the columns our
recorder writes, filled the way our recorder fills them for that venue:

  update ids    binance_futures: first = pu (prev_final_update_id), last = u, as our recorder
                keeps them (the export then takes first = pu + 1, for both recordings)
                bybit_linear: first = last = u; kraken: no ids, the exchange time in both
  times         receive time and exchange time to milliseconds, each from its own unit
  kraken        each snapshot cut to the best 100 levels a side, the depth we record. Our
                export's trimmer takes the depth from the snapshot's size, so an uncut
                1,000-level snapshot would never be cut (the rules: a deeper book is cut to
                the levels we record)
  bybit         "snapshots" of fewer than 20 levels dropped: a top-of-book feed that some of
                their Bybit files carry next to the full book (maic, drop_top_of_book_snapshots);
                the number dropped is reported
  trade ids     Bybit's UUIDs hashed the way our recorder hashes them; R2 skips Bybit anyway
  liquidations  their side is the liquidation ORDER's ("BUY" closes a short). Our recorder keeps
                the order's side on Binance and the POSITION's side on Bybit, so Bybit's is flipped
                here, and the export then labels both recordings by the position closed
  mark_price    -> funding: mark price, funding rate, next funding time
  open_interest -> open_interest, at the exchange's snapshot time (their "timestamp")

Prints what it read and what it dropped, per series and day.
"""
import argparse
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

VENUES = {"binance_futures": "binance_futures", "bybit_linear": "bybit", "kraken": "kraken_spot"}
KRAKEN_LEVELS = 100
TOB_ROWS = 20                     # a real snapshot has more levels than this (maic MIN_SNAPSHOT_ROWS)


def to_ms(col: str) -> pl.Expr:
    """An epoch time in s, ms, us or ns (told from its size) -> ms."""
    x = pl.col(col).cast(pl.Int64)
    return (pl.when(x > 10**17).then(x // 1_000_000).when(x > 10**14).then(x // 1_000)
            .when(x > 10**11).then(x).otherwise(x * 1_000))


def exchange_time(df: pl.DataFrame, candidates=("event_time", "transaction_time", "received_time")) -> str:
    """The first of the candidate time columns the file has and fills (maic's normalize does the same),
    passing over one that only copies received_time: their Kraken files fill event_time with their
    receive time in every row, and hold Kraken's own time in transaction_time (found 1 Jan 2027 with
    key_check.py and time_columns.py). Taken as the exchange time, it photographed their Kraken books
    on their receive clock and ours on Kraken's."""
    for c in candidates:
        if c not in df.columns or df[c].null_count() == df.height:
            continue
        if c != "received_time" and "received_time" in df.columns and \
                df.select((to_ms(c) == to_ms("received_time")).all()).item():
            continue                          # a copy of the receive time, not the exchange's
        return c
    raise ValueError(f"no usable time column among {candidates}")


def trade_id_like_ours(raw) -> int:
    from crypto_lob_stream.exchanges import BybitExchange
    return BybitExchange._trade_id(raw)


def read_hours(root: Path, exchange: str, kind: str, symbol: str, day: date, hour: int | None = None) -> pl.DataFrame:
    """Their files for one day (or, with `hour`, one hour of it)."""
    folder = root / exchange / kind / symbol / day.isoformat()
    pattern = f"{hour:02d}.parquet" if hour is not None else "[0-2][0-9].parquet"
    files = sorted(folder.glob(pattern)) if folder.is_dir() else []
    return pl.concat([pl.read_parquet(f) for f in files], how="diagonal_relaxed") if files else pl.DataFrame()


def file_id(p: Path) -> str:
    """The file's size and a hash of all of it (BLAKE2b, read 8 MiB at a time): any change to its
    contents changes it, whatever its size or modification time."""
    import hashlib
    h = hashlib.blake2b(digest_size=16)
    with p.open("rb") as f:
        for block in iter(lambda: f.read(8 << 20), b""):
            h.update(block)
    return f"{p.stat().st_size}\t{h.hexdigest()}"


def source_files(root: Path, exchange: str, symbol: str, day: date) -> str:
    """Their files a day is made from, by kind, hour and size: an hour missing at first (a 404)
    and downloaded later changes it, and the day is converted again."""
    lines = []
    for kind_dir in sorted(root.joinpath(exchange).glob("*")):
        folder = kind_dir / symbol / day.isoformat()
        for f in sorted(folder.glob("[0-2][0-9].parquet")) if folder.is_dir() else []:
            lines.append(f"{kind_dir.name}/{f.name}\t{file_id(f)}")
    return "\n".join(lines) + "\n"


def hour_file(out: Path, table: str, venue: str, folder: str, day: date, hour: int) -> Path:
    """Where one hour goes: a flush file in the recorder's layout, named, as the recorder names
    them, for when it was saved: the end of the hour."""
    end = datetime(day.year, day.month, day.day, hour, tzinfo=timezone.utc) + timedelta(hours=1)
    return out / table / venue / folder / f"{end:%Y-%m-%d-%H%M%S}.parquet"


def book(venue: str, df: pl.DataFrame, exchange_name: str, asset: str) -> tuple[pl.DataFrame, pl.DataFrame, dict]:
    """(depth, snapshots, notes) from one day of their order-book rows, in file order."""
    notes = {"rows_in": df.height}
    if df.is_empty():
        return pl.DataFrame(), pl.DataFrame(), notes
    have = set(df.columns)
    opt = lambda c: pl.col(c).cast(pl.Int64) if c in have else pl.lit(None, pl.Int64)   # noqa: E731
    d = df.select(
        to_ms("received_time").alias("timestamp_ms"),
        to_ms(exchange_time(df)).alias("exchange_ts"),
        pl.col("event_type").cast(pl.String),
        pl.col("side").cast(pl.String).str.to_lowercase(),
        pl.col("price").cast(pl.Float64),
        pl.col("quantity").cast(pl.Float64),
        opt("first_update_id").alias("_first"), opt("final_update_id").alias("_final"),
        opt("prev_final_update_id").alias("_prev"),
    ).with_row_index("_row")
    # one snapshot message = the snapshot rows with the same receive time and final id
    snap = d.filter(pl.col("event_type") == "snapshot")
    if venue == "bybit_linear" and snap.height:
        size = snap.group_by(["timestamp_ms", "_final"]).agg(pl.len().alias("_n"))
        small = size.filter(pl.col("_n") < TOB_ROWS)
        notes["small_snapshots_dropped"] = small.height
        snap = snap.join(small.select("timestamp_ms", "_final"), on=["timestamp_ms", "_final"], how="anti",
                         nulls_equal=True, maintain_order="left")
    if venue == "kraken" and snap.height:
        before = snap.height
        rank = pl.when(pl.col("side") == "bid").then(-pl.col("price")).otherwise(pl.col("price"))
        snap = (snap.with_columns(rank.rank("ordinal").over(["timestamp_ms", "side"]).alias("_rank"))
                .filter(pl.col("_rank") <= KRAKEN_LEVELS).drop("_rank").sort("_row"))
        notes["snapshot_levels_cut"] = before - snap.height
    if venue == "binance_futures":
        first, last = pl.col("_prev"), pl.col("_final")
    elif venue == "bybit_linear":
        first = last = pl.col("_final")
    else:                                  # kraken: no ids, like ours
        first = last = pl.col("exchange_ts")
    meta = [pl.lit(exchange_name).alias("exchange"), pl.lit(asset).alias("asset")]
    depth = d.filter(pl.col("event_type") == "update").select(
        "timestamp_ms", "exchange_ts", *meta, "side", "price", "quantity",
        first.alias("first_update_id"), last.alias("last_update_id"))
    snaps = snap.select("timestamp_ms", *meta, "side", "price", "quantity",
                        (pl.col("exchange_ts") if venue == "kraken" else pl.col("_final")).alias("last_update_id"))
    notes.update(depth_rows=depth.height, snapshot_rows=snaps.height)
    return depth, snaps, notes


def trades(venue: str, df: pl.DataFrame, exchange_name: str, asset: str) -> pl.DataFrame:
    if df.is_empty():
        return df
    tcol = exchange_time(df, ("trade_time", "event_time", "received_time"))
    ids = df["trade_id"].cast(pl.String)
    as_int = (ids.map_elements(trade_id_like_ours, return_dtype=pl.Int64) if venue == "bybit_linear"
              else ids.cast(pl.Int64, strict=False))
    return df.select(
        to_ms("received_time").alias("timestamp_ms"), to_ms(tcol).alias("exchange_ts"),
        pl.lit(exchange_name).alias("exchange"), pl.lit(asset).alias("asset"),
        pl.lit(None, pl.Int64).alias("trade_id"),
        pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64),
        pl.col("is_buyer_maker").cast(pl.Boolean).alias("buyer_maker"),
        pl.lit(None, pl.Int32).alias("fill_count"),
    ).with_columns(as_int.alias("trade_id"))


def funding(df: pl.DataFrame, exchange_name: str, asset: str) -> pl.DataFrame:
    if df.is_empty():
        return df
    return df.select(
        to_ms("received_time").alias("timestamp_ms"), to_ms(exchange_time(df)).alias("exchange_ts"),
        pl.lit(exchange_name).alias("exchange"), pl.lit(asset).alias("asset"),
        pl.col("mark_price").cast(pl.Float64), pl.col("funding_rate").cast(pl.Float64),
        to_ms("next_funding_time").alias("next_funding_ms"))


def open_interest(df: pl.DataFrame, exchange_name: str, asset: str) -> pl.DataFrame:
    if df.is_empty():
        return df
    value = (pl.col("sum_open_interest_value").cast(pl.Float64) if "sum_open_interest_value" in df.columns
             else pl.lit(None, pl.Float64))
    return df.select(
        to_ms("received_time").alias("timestamp_ms"), to_ms("timestamp").alias("exchange_ts"),
        pl.lit(exchange_name).alias("exchange"), pl.lit(asset).alias("asset"),
        pl.col("sum_open_interest").cast(pl.Float64).alias("open_interest"), value.alias("open_interest_value"))


def liquidations(venue: str, df: pl.DataFrame, exchange_name: str, asset: str) -> pl.DataFrame:
    if df.is_empty():
        return df
    order_side = pl.col("side").cast(pl.String).str.to_lowercase()
    # Bybit: our recorder keeps the position's side, the opposite of the order's
    side = (pl.when(order_side == "buy").then(pl.lit("sell")).when(order_side == "sell").then(pl.lit("buy"))
            if venue == "bybit_linear" else order_side)
    tcol = exchange_time(df, ("event_time", "trade_time", "received_time"))
    return df.select(
        to_ms("received_time").alias("timestamp_ms"), to_ms(tcol).alias("exchange_ts"),
        pl.lit(exchange_name).alias("exchange"), pl.lit(asset).alias("asset"),
        side.alias("side"), pl.col("price").cast(pl.Float64), pl.col("quantity").cast(pl.Float64))


def convert(src: Path, out: Path, start: date, end: date, venues=VENUES, symbols=None,
            adopt_old_markers: bool = False) -> list[dict]:
    """Every series and day in the window, an hour at a time: a day of a busy book is about a
    hundred million rows, more than a laptop's memory, and every step here works on rows or on one
    snapshot message, which never spans two of their hourly files. Each hour is written as a flush
    file in the recorder's layout, which the export reads. ``symbols``: {(venue, plain symbol): our
    asset name}. A day is marked done only once all its hours are written, with the list of their
    files it was made from; a day whose files have changed is converted again. A marker from before
    that list was kept can't say what it was made from, so the day is converted again, unless
    ``adopt_old_markers``: the caller knows the files haven't changed since, and the current list
    is recorded."""
    from crypto_lob_stream.venues import native_symbol
    report = []
    for venue, exchange in venues.items():
        for sym_dir in sorted((src / exchange / "orderbook").glob("*")) if (src / exchange / "orderbook").is_dir() else []:
            sym = sym_dir.name
            asset = (symbols or {}).get((venue, sym), sym)
            folder = native_symbol(venue, asset)
            d = start
            while d <= end:
                notes = {"series": f"{venue}.{asset}", "day": d.isoformat()}
                done = out / "_done" / venue / folder / d.isoformat()
                sources = source_files(src, exchange, sym, d)
                if done.exists():
                    before = done.read_text()
                    if before == "" and adopt_old_markers:   # from before sources were kept: adopted on request
                        done.write_text(sources)
                        before = sources
                    if before == sources:             # finished in an earlier run, from the same files
                        report.append({**notes, "skipped": "converted before"})
                        d += timedelta(days=1)
                        continue
                    notes["redone"] = "marker from an earlier version" if before == "" else "their files changed since"
                    done.unlink()                     # gone before any hour is rewritten: a crash midway isn't done
                for h in range(24):
                    dep, snp, n = book(venue, read_hours(src, exchange, "orderbook", sym, d, h), venue, asset)
                    for k, v in n.items():
                        notes[k] = notes.get(k, 0) + v
                    tables = {"depth": dep, "snapshots": snp,
                              "trades": trades(venue, read_hours(src, exchange, "trades", sym, d, h), venue, asset)}
                    if venue != "kraken":
                        tables["funding"] = funding(read_hours(src, exchange, "mark_price", sym, d, h), venue, asset)
                        tables["open_interest"] = open_interest(read_hours(src, exchange, "open_interest", sym, d, h),
                                                                venue, asset)
                        tables["liquidations"] = liquidations(venue, read_hours(src, exchange, "liquidations", sym, d, h),
                                                              venue, asset)
                    for table, df in tables.items():
                        path = hour_file(out, table, venue, folder, d, h)
                        if df.height:
                            path.parent.mkdir(parents=True, exist_ok=True)
                            tmp = path.with_suffix(".part")
                            df.write_parquet(tmp, compression="zstd")
                            tmp.replace(path)         # a half-written file never looks finished
                        else:
                            path.unlink(missing_ok=True)
                        notes[f"{table}_out"] = notes.get(f"{table}_out", 0) + df.height
                    del dep, snp, tables
                done.parent.mkdir(parents=True, exist_ok=True)
                tmp = done.with_name(done.name + ".part")
                tmp.write_text(sources)               # only once every hour of the day is written
                tmp.replace(done)
                report.append(notes)
                d += timedelta(days=1)
    return report


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--cryptohftdata", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--start", type=date.fromisoformat, default=date(2026, 12, 18))
    ap.add_argument("--end", type=date.fromisoformat, default=date(2026, 12, 26))
    ap.add_argument("--venues", nargs="+", choices=sorted(VENUES), help="only these of our venues (default: all)")
    ap.add_argument("--adopt-old-markers", action="store_true",
                    help="keep days marked done by an earlier version, which kept no file list; only if their "
                         "files haven't changed since")
    args = ap.parse_args()
    venues = {v: VENUES[v] for v in args.venues} if args.venues else VENUES
    for row in convert(args.cryptohftdata.expanduser(), args.out.expanduser(), args.start, args.end, venues,
                       adopt_old_markers=args.adopt_old_markers):
        print(json.dumps(row))


if __name__ == "__main__":
    main()
