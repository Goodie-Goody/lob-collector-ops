#!/usr/bin/env python3
"""Run the second-recording comparison of docs/SECOND_RECORDING.md: both recordings through the same
export and feature build (crypto-lob-stream's own, the version installed), then the pass rules R1-R7
(compare/rules.py) per series, and a verdict.

    compare/run.py --ours ~/second-recording/ours --theirs ~/second-recording/theirs-raw \\
                   --work ~/second-recording/work --out ~/second-recording/results

--ours is compare/fetch_ours.py's folder, --theirs compare/to_raw.py's. Writes only numbers:
{out}/results.json and {out}/results.md, with the package version, the window, each series' verdict,
every rule's level and measured values, the shares of minutes known in only one source, and the tick
sizes used. Neither recording's data goes into them.

Tick sizes (R4) are read from each exchange's public instrument list when this runs, and recorded with
the results; --ticks FILE takes them from a JSON file ({"binance_futures.BTCUSDT": 0.1, ...}) instead.
"""
import argparse
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl

import rules
from fetch_ours import ASSETS, END, START, WARMUP, days
from to_raw import file_id

SERIES = [f"{v}.{a}{q}" for v, q in (("binance_futures", "USDT"), ("bybit_linear", "USDT"), ("kraken", "USD"))
          for a in ASSETS]
PERPS = ("binance_futures", "bybit_linear")


# ── tick sizes ───────────────────────────────────────────────────────────────────────────────────────

def ticks_from_exchanges(series=SERIES, get=None) -> dict:
    """{series: tick size} from the exchanges' public instrument lists."""
    if get is None:
        import urllib.request

        def get(url):
            with urllib.request.urlopen(url, timeout=20) as r:
                return json.load(r)
    out = {}
    for s in series:
        venue, sym = s.split(".")
        if venue == "binance_futures":
            info = get("https://fapi.binance.com/fapi/v1/exchangeInfo")
            one = next(x for x in info["symbols"] if x["symbol"] == sym)
            out[s] = float(next(f["tickSize"] for f in one["filters"] if f["filterType"] == "PRICE_FILTER"))
        elif venue == "bybit_linear":
            info = get(f"https://api.bybit.com/v5/market/instruments-info?category=linear&symbol={sym}")
            out[s] = float(info["result"]["list"][0]["priceFilter"]["tickSize"])
        elif venue == "kraken":
            base = sym.removesuffix("USD")
            info = get(f"https://api.kraken.com/0/public/AssetPairs?pair={'XBT' if base == 'BTC' else base}USD")
            out[s] = float(next(iter(info["result"].values()))["tick_size"])
    return out


# ── reading one source's exported files ──────────────────────────────────────────────────────────────

def _names(series):
    from crypto_lob_stream.export import VENUES, venue_symbol
    from crypto_lob_stream.venues import canonical_series, split_series
    venue, symbol = split_series(canonical_series(series))
    return venue, VENUES[venue], venue_symbol(venue, symbol)


def read_trades(work: Path, series: str, start=START, end=END) -> pl.DataFrame:
    _, vid, asset = _names(series)
    paths = [p for d in days(start, end) for p in sorted((work / "raw" / vid / "trades" / asset / str(d)).glob("*.parquet"))]
    if not paths:
        return pl.DataFrame(schema={"trade_time": pl.Int64, "price": pl.Float64, "quantity": pl.Float64,
                                    "is_buyer_maker": pl.Boolean, "trade_id": pl.Int64})
    return pl.concat([pl.read_parquet(p) for p in paths], how="diagonal_relaxed")


def read_perp(work: Path, series: str, table: str, start=START, end=END) -> pl.DataFrame:
    _, vid, asset = _names(series)
    paths = [p for d in days(start, end) if (p := work / "raw" / vid / table / asset / f"{d}.parquet").exists()]
    if not paths:
        return pl.DataFrame()
    return pl.concat([pl.read_parquet(p) for p in paths], how="diagonal_relaxed")


def read_feats(work: Path, series: str, start=START, end=END) -> pl.DataFrame:
    from crypto_lob_stream.features import read_features
    lo = datetime(start.year, start.month, start.day, tzinfo=timezone.utc)
    hi = datetime(end.year, end.month, end.day, tzinfo=timezone.utc) + timedelta(days=1)
    f = read_features(str(work), series)
    t = pl.col("time").dt.replace_time_zone("UTC") if f.schema["time"].time_zone is None else pl.col("time")
    # a minute is in the window if it starts in it: "time" is its end
    return f.with_columns(t.dt.cast_time_unit("ms").alias("time")).filter(
        (pl.col("time") > lo) & (pl.col("time") <= hi))


# ── the rules for one series ─────────────────────────────────────────────────────────────────────────

# R2 matches trades by the exchange's own id, and is skipped where a source doesn't keep it
# (SECOND_RECORDING.md, "Trade ids are matched only where both keep the exchange's own id")
OWN_TRADE_IDS_LOST = {
    "bybit_linear": "Bybit's trade ids are UUID strings; CryptoHFTData stores trade_id as an INT64 of its own, "
                    "so the exchange's id isn't kept and trades can't be matched one by one",
}


def compare_series(series: str, a: Path, b: Path, tick: float | None, start=START, end=END) -> dict:
    venue = series.split(".")[0]
    fa, fb = read_feats(a, series, start, end), read_feats(b, series, start, end)
    k = rules.known_minutes(fa, fb)
    both = k["both"]
    ta, tb = read_trades(a, series, start, end), read_trades(b, series, start, end)
    results = [rules.r1_depth(fa, fb, both), rules.r2_trades(ta, tb, both), rules.r3_trade_minutes(ta, tb, both)]
    results.append(rules.r4_spread(fa, fb, both, tick) if tick else
                   rules._result("R4", "skipped", {}, "no tick size"))
    if venue in PERPS:
        lo = int(datetime(start.year, start.month, start.day, tzinfo=timezone.utc).timestamp() * 1000)
        hi = int(datetime(end.year, end.month, end.day, tzinfo=timezone.utc).timestamp() * 1000) + 86_400_000
        results += [rules.r5_funding(read_perp(a, series, "funding", start, end), read_perp(b, series, "funding", start, end),
                                     both, lo, hi),
                    rules.r6_open_interest(fa, fb, both),
                    rules.r7_liquidations(read_perp(a, series, "liquidations", start, end),
                                          read_perp(b, series, "liquidations", start, end), both)]
    else:
        results += [rules._result(r, "skipped", {}, "not a perpetual") for r in ("R5", "R6", "R7")]
    if venue in OWN_TRADE_IDS_LOST:
        results[1] = rules._result("R2", "skipped", {"trades_a": ta.height, "trades_b": tb.height},
                                   OWN_TRADE_IDS_LOST[venue])
    return {"series": series, "verdict": rules.verdict(results), "minutes_known_both": len(both),
            "minutes_known_ours_only_share": k["only_a_share"], "minutes_known_theirs_only_share": k["only_b_share"],
            "rules": results}


def fingerprint(raw: Path, series=SERIES, start=START, end=END) -> str:
    """What an export was made from: the package version and every raw file of the series dated from
    the warm-up day to the day after the window (an hour's file is named by its end), by name, size
    and a hash of its whole contents (to_raw.file_id). A changed or added file changes it. Files are
    hashed four at a time; for the full window this reads every byte once (minutes, not hours)."""
    import hashlib
    from concurrent.futures import ThreadPoolExecutor

    import crypto_lob_stream
    from crypto_lob_stream.venues import native_symbol
    h = hashlib.sha256(crypto_lob_stream.__version__.encode())
    folders = {native_symbol(s.split(".")[0], s.split(".")[1]) for s in series}
    dates = {str(d) for d in days(start - WARMUP, end + timedelta(days=1))}
    files = []
    for p in sorted(raw.rglob("*.parquet")):
        rel = p.relative_to(raw).as_posix()
        if any(f"/{f}/" in f"/{rel}" for f in folders) and p.name[:10] in dates:
            files.append((rel, p))
    with ThreadPoolExecutor(4) as pool:
        for (rel, _), fid in zip(files, pool.map(lambda x: file_id(x[1]), files), strict=True):
            h.update(f"{rel}\t{fid}\n".encode())
    return h.hexdigest()


def _read_marker(done: Path):
    try:
        return json.loads(done.read_text())
    except (OSError, ValueError):
        return None                                  # missing or half-written: not done


def _write_marker(done: Path, value: dict):
    tmp = done.with_name(done.name + ".part")
    tmp.write_text(json.dumps(value))
    tmp.replace(done)                                # whole or not at all


def _overlap(a: Path, b: Path) -> bool:
    a, b = a.expanduser().resolve(), b.expanduser().resolve()
    return a == b or a in b.parents or b in a.parents


def check_paths(recordings, works):
    """A work folder is cleared before it is rebuilt, so none may be, hold or sit inside a recording."""
    for w in works:
        for r in recordings:
            if _overlap(w, r):
                raise SystemExit(f"work folder {w} overlaps recording {r}: use a separate --work folder")


def build_start(raw: Path, start=START) -> date:
    """Where a recording's build starts: the warm-up day before the window if it has that day's book
    (so the book is already rebuilt at the window's first minute), else the window's own start. The
    rules read only the window's minutes either way."""
    warm = start - WARMUP
    return warm if (raw / "depth").is_dir() and any((raw / "depth").rglob(f"{warm}*.parquet")) else start


def has_book(raw: Path) -> bool:
    return (raw / "depth").is_dir() and any((raw / "depth").rglob("*.parquet"))


def build(raw: Path, work: Path, series=SERIES, start=START, end=END, workers: int = 2, export_workers: int = 2,
          adopt_old_markers: str | None = None, recordings=()):
    """Export, then features. A finished export is skipped on a re-run only if it was made from the
    same raw files with the same package (its marker holds that fingerprint, and is written whole,
    last); otherwise the work folder is cleared and both are made again. A marker from before
    fingerprints were kept can't say what it was made from, so it is rebuilt, unless
    ``adopt_old_markers`` names the package version it was built with: the caller knows the files
    haven't changed since, and that version must be the one installed now (else it is refused), so
    neither the inputs nor the code differ. Today's fingerprint is then recorded. ``recordings``: every input recording, none of which the work folder may overlap.
    The feature build skips finished months itself. Features run `workers` series at a time, each in
    its own process (numba inside), and each can take ~3 GB at its peak."""
    import shutil

    from crypto_lob_stream.export import run_export
    from crypto_lob_stream.features import build_features
    check_paths({raw, *recordings}, [work])
    if not has_book(raw):
        raise SystemExit(f"{raw} has no recorded book (no depth files): converted or downloaded yet?")
    done = work / "_export_done.json"
    want = {"series": sorted(series), "start": str(start), "end": str(end), "inputs": fingerprint(raw, series, start, end)}
    have = _read_marker(done)
    if adopt_old_markers and have is not None and "inputs" not in have:
        import crypto_lob_stream
        if adopt_old_markers != crypto_lob_stream.__version__:
            raise SystemExit(f"{work} was built with crypto-lob-stream {adopt_old_markers}; {crypto_lob_stream.__version__} "
                             "is installed: can't adopt a build made with other code (install it, or rebuild)")
    if adopt_old_markers and have is not None and "inputs" not in have and \
            {k: have.get(k) for k in ("series", "start", "end")} == {k: want[k] for k in ("series", "start", "end")}:
        print(f"{work}: export marker from an earlier version, adopted as asked", flush=True)
        _write_marker(done, want)
        have = want
    if have != want:
        if work.exists():
            shutil.rmtree(work)                      # made from other files: none of it can be kept
        stats = run_export(str(raw), str(work), list(series), start, end, workers=export_workers)
        empty = [st["series"] for st in stats if not st.get("book_rows")]
        if empty:
            raise SystemExit(f"exporting {raw} found no book for {', '.join(empty)}: not marking it done")
        work.mkdir(parents=True, exist_ok=True)
        _write_marker(done, want)
    build_features(str(work), str(work), list(series), start, end, workers=workers)


def markdown(report: dict) -> str:
    lines = [f"# Second recording: results ({report['window']})", "",
             f"crypto-lob-stream {report['package']}, run {report['run_at']}. Rules: docs/SECOND_RECORDING.md.", "",
             "| Series | Verdict | Minutes known in both | Ours only | Theirs only |", "|---|---|---|---|---|"]
    for s in report["series"]:
        lines.append(f"| {s['series']} | {s['verdict']} | {s['minutes_known_both']:,} | "
                     f"{s['minutes_known_ours_only_share']:.2%} | {s['minutes_known_theirs_only_share']:.2%} |")
    for s in report["series"]:
        lines += ["", f"## {s['series']}: {s['verdict']}", "", "| Rule | Level | Values | Note |", "|---|---|---|---|"]
        for r in s["rules"]:
            vals = ", ".join(f"{k} {v:.6g}" if isinstance(v, float) else f"{k} {v}" for k, v in r["values"].items())
            lines.append(f"| {r['rule']} | {r['level']} | {vals} | {r['note']} |")
    return "\n".join(lines) + "\n"


def main():
    import crypto_lob_stream
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for a in ("--ours", "--theirs", "--work", "--out"):
        ap.add_argument(a, required=True, type=Path)
    ap.add_argument("--ticks", type=Path, help="tick sizes as JSON, instead of asking the exchanges")
    ap.add_argument("--series", nargs="*", default=SERIES)
    ap.add_argument("--workers", type=int, default=2, help="series whose features are built at once (each up to ~3 GB)")
    ap.add_argument("--export-workers", type=int, default=2,
                    help="series exported at once, in one process (a busy book's export can take several GB)")
    ap.add_argument("--adopt-old-markers", metavar="VERSION",
                    help="keep builds marked finished by an earlier version of this script, which kept no "
                         "fingerprint: give the crypto-lob-stream version they were built with (the results "
                         "file names it); only if the recordings haven't changed since, and only while that "
                         "version is installed")
    args = ap.parse_args()
    ours, theirs, work, out = (p.expanduser() for p in (args.ours, args.theirs, args.work, args.out))
    check_paths([ours, theirs], [work / "ours", work / "theirs"])   # before anything is built or cleared
    for name, raw in (("ours", ours), ("theirs", theirs)):          # both there before hours of building
        if not has_book(raw):
            raise SystemExit(f"--{name} {raw} has no recorded book (no depth files): converted or downloaded yet?")
    ticks = json.loads(args.ticks.read_text()) if args.ticks else ticks_from_exchanges(args.series)
    for name, raw in (("ours", ours), ("theirs", theirs)):
        first = build_start(raw)
        print(f"building {name} from {first}", flush=True)
        build(raw, work / name, args.series, first, workers=args.workers, export_workers=args.export_workers,
              adopt_old_markers=args.adopt_old_markers, recordings=(ours, theirs))
    report = {"window": f"{START} 00:00 to {END + timedelta(days=1)} 00:00 UTC",
              "package": crypto_lob_stream.__version__,
              "run_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
              "ticks": ticks, "a_is": "ours", "b_is": "theirs (CryptoHFTData)",
              "series": [compare_series(s, work / "ours", work / "theirs", ticks.get(s)) for s in args.series]}
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(json.dumps(report, indent=1, default=str))
    (out / "results.md").write_text(markdown(report))
    print(markdown(report))


if __name__ == "__main__":
    main()
