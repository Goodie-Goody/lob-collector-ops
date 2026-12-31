"""Where the two recordings differ, for the rules that failed: times and counts only, no prices, sizes or
other recorded values, so the output can be shared (SECOND_RECORDING.md: only comparison numbers are).

    cd compare; python explain.py --work ~/second-recording/work

For each series: the stretches of minutes whose book only one source knows; the minutes where 2-bp depth
(R1) or the spread (R4) is missing on one side or differs by more than the rule's "sound" allowance; and
for perpetuals, each funding payment either source missed (R5) and how many published rates differ.

Then, under "added after the results", checks that were not in the rules (31 Dec 2026), which explain
the verdicts without changing them:

* R5 counting only payments where both sources have a rate in the minute before;
* with --referee, the rate the exchange says it paid at each payment, from its public funding history,
  and which source's rate in force matches it;
* how often each book reaches 2 bps (qc_book_depth_2bps_coverage), and how well order-flow imbalance
  from the best 1, 5 and 10 levels agrees, which both books cover whatever their depth;
* with --ours, on Kraken, how many of our recorded messages the replay could have read as one (rows of
  one side, ids and receive time with a price twice: two messages, issue #59), and how many minutes
  whose spread differs come within a minute after one.
"""
import argparse
import json
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import polars as pl

import rules
from run import END, PERPS, SERIES, START, read_feats, read_perp


def utc(minute: int) -> str:
    return datetime.fromtimestamp(minute * 60, timezone.utc).strftime("%d %b %H:%M")


def stretches(label: str, minutes, top: int = 6):
    """The longest runs of consecutive minutes, with their start and end (UTC)."""
    runs = []
    for m in sorted(minutes):
        if runs and m == runs[-1][1] + 1:
            runs[-1][1] = m
        else:
            runs.append([m, m])
    print(f"  {label}: {len(minutes)} minutes in {len(runs)} stretches")
    for a, b in sorted(runs, key=lambda r: r[0] - r[1])[:top]:
        print(f"    {utc(a)} to {utc(b + 1)} UTC, {b - a + 1} min")


def book_minutes(label, fa, fb, both, column):
    """Minutes known in both where the column is missing on one side."""
    a = fa.select(rules.minute_of_features(fa), column)
    b = fb.select(rules.minute_of_features(fb), column)
    j = a.join(b, on="minute", suffix="_b", how="full", coalesce=True).filter(pl.col("minute").is_in(list(both)))
    stretches(f"{label}: missing in ours only", j.filter(pl.col(column).is_null() & pl.col(f"{column}_b").is_not_null())["minute"])
    stretches(f"{label}: missing in theirs only", j.filter(pl.col(column).is_not_null() & pl.col(f"{column}_b").is_null())["minute"])
    return j.drop_nulls([column, f"{column}_b"])


def paid_rates(series: str, lo_ms: int, hi_ms: int) -> dict:
    """{payment time (ms): rate} from the exchange's public funding history."""
    venue, asset = series.split(".")
    if venue == "binance_futures":
        url = (f"https://fapi.binance.com/fapi/v1/fundingRate?symbol={asset}&startTime={lo_ms}"
               f"&endTime={hi_ms}&limit=1000")
        rows = json.load(urllib.request.urlopen(url, timeout=30))
        return {int(r["fundingTime"]) // 1000 * 1000: float(r["fundingRate"]) for r in rows}
    url = (f"https://api.bybit.com/v5/market/funding/history?category=linear&symbol={asset}"
           f"&startTime={lo_ms}&endTime={hi_ms}&limit=200")
    rows = json.load(urllib.request.urlopen(url, timeout=30))["result"]["list"]
    return {int(r["fundingRateTimestamp"]) // 1000 * 1000: float(r["fundingRate"]) for r in rows}


def merged_kraken_messages(ours: Path, series: str):
    """Minutes (as minute numbers) with a run of rows the replay reads as one message, though a price
    appears twice in it: two messages of one side, with the same ids and receive time (#59). The
    runs are cut as reconstruct() 0.14.1 cuts them: on a change of ids or receive time, or a bid after
    an ask."""
    _, pair = series.split(".")
    folder = ours / "depth" / "kraken" / pair[:-3] / pair[-3:]
    out = set()
    for f in sorted(folder.glob("*.parquet")):
        d = pl.read_parquet(f, columns=["timestamp_ms", "side", "price", "first_update_id", "last_update_id"])
        key = pl.struct("first_update_id", "last_update_id", "timestamp_ms")
        start = (key != key.shift(1)).fill_null(True) | ((pl.col("side") == "bid") & (pl.col("side").shift(1) == "ask"))
        d = d.with_columns(start.cum_sum().alias("_g"))
        twice = d.group_by("_g", "side", "price").agg(pl.len().alias("n"), pl.col("timestamp_ms").first()).filter(pl.col("n") > 1)
        out |= set((twice["timestamp_ms"] // 60_000).to_list())
    return out


def explain(work: Path, series: str, referee: bool = False, ours: Path | None = None):
    print(f"\n## {series}")
    fa, fb = read_feats(work / "ours", series), read_feats(work / "theirs", series)
    k = rules.known_minutes(fa, fb)
    both = k["both"]
    stretches("book known in ours only", k["a"] - k["b"])
    stretches("book known in theirs only", k["b"] - k["a"])

    d = book_minutes("R1 depth", fa, fb, both, "book_depth_2bps_min")
    far = d.filter(rules.rel_diff(pl.col("book_depth_2bps_min"), pl.col("book_depth_2bps_min_b")) > 0.05)
    stretches("R1 depth differs by more than 5%", far["minute"])

    s = book_minutes("R4 spread", fa, fb, both, "book_spread_bps_last")
    s = s.join(fa.select(rules.minute_of_features(fa), "mid_last").join(
        fb.select(rules.minute_of_features(fb), "mid_last"), on="minute", suffix="_b"), on="minute")
    stretches("R4 spread differs (both books known)", s.filter(
        (pl.col("book_spread_bps_last") * pl.col("mid_last") - pl.col("book_spread_bps_last_b") * pl.col("mid_last_b")).abs()
        / pl.col("mid_last") > 1e-9)["minute"])

    def extra():
        print("  -- added after the results (31 Dec 2026): explains, does not change the verdict --")
        cov = "qc_book_depth_2bps_coverage"
        for who, f in (("ours", fa), ("theirs", fb)):
            if cov in f.columns:
                c = f.select(rules.minute_of_features(f), cov).filter(pl.col("minute").is_in(list(both)))[cov]
                print(f"  2-bp band reached ({who}): mean {c.mean():.3f} of each minute; minutes below 0.5: {(c < 0.5).sum()}")
        for col in ("ofi_book_l1_quote", "ofi_book_l5_quote", "ofi_book_l10_quote"):
            if col in fa.columns and col in fb.columns:
                pair = rules._pair(fa, fb, col, both)
                rho = rules._spearman(pair, col, f"{col}_b")
                print(f"  {col}: spearman {rho:.4f} over {pair.height} minutes" if rho is not None else f"  {col}: too few minutes")
        if ours is not None and series.startswith("kraken."):
            merged = merged_kraken_messages(ours, series)
            wide = set(s.filter((pl.col("book_spread_bps_last") * pl.col("mid_last")
                                 - pl.col("book_spread_bps_last_b") * pl.col("mid_last_b")).abs()
                                / pl.col("mid_last") > 1e-9)["minute"].to_list())
            near = {m for m in wide if m in merged or m - 1 in merged}
            print(f"  Kraken: minutes with two messages read as one (#59): {len(merged)}; of the {len(wide)} minutes "
                  f"whose spread differs, {len(near)} come within a minute after one")
    if series.split(".")[0] not in PERPS:
        extra()
        return
    lo = int(datetime(START.year, START.month, START.day, tzinfo=timezone.utc).timestamp() * 1000)
    hi = int(datetime(END.year, END.month, END.day, tzinfo=timezone.utc).timestamp() * 1000) + 86_400_000
    ua, ub = read_perp(work / "ours", series, "funding"), read_perp(work / "theirs", series, "funding")
    sa, sb = rules.settlements(ua, lo, hi), rules.settlements(ub, lo, hi)
    for t in sa:
        why = ("neither has a rate in the minute before" if sa[t] is None and sb[t] is None else
               "ours has no rate in the minute before" if sa[t] is None else
               "theirs has no rate in the minute before" if sb[t] is None else
               "the rates in force differ" if abs(sa[t] - sb[t]) > rules.RATE_TOL else None)
        if why:
            print(f"  R5 payment {utc(t // 60_000)} UTC missed: {why}")
    cols = ["exchange_ts", "funding_rate"]
    a = ua.select(cols).unique("exchange_ts", keep="last")
    b = ub.select(cols).unique("exchange_ts", keep="last")
    j = a.join(b, on="exchange_ts", suffix="_b").drop_nulls()
    off = j.filter((pl.col("funding_rate") - pl.col("funding_rate_b")).abs() > rules.RATE_TOL)
    print(f"  R5 rates published at the same time: {j.height}, of which {off.height} differ by more than "
          f"{rules.RATE_TOL:g}; rates only ours has: {a.height - j.height}, only theirs: {b.height - j.height}")
    if off.height:
        p10 = (off["funding_rate"] - off["funding_rate_b"]).abs().log10().floor().cast(pl.Int64)
        sizes = sorted(p10.value_counts().rows())
        print("    size of the differences: " + ", ".join(f"{n} near 1e{e}" for e, n in sizes))
        stretches("    when", set((off["exchange_ts"] // 60_000).to_list()), top=3)
    extra()
    shared = [t for t in sa if (t // 60_000 - 1) in both]
    missed = [t for t in shared if sa[t] is None or sb[t] is None or abs(sa[t] - sb[t]) > rules.RATE_TOL]
    print(f"  R5 on payments whose minute before is known in both: {len(shared)} payments, {len(missed)} missed")
    if referee:
        try:
            paid = paid_rates(series, lo, hi)
        except Exception as e:                      # noqa: BLE001  the exchange's API, from the laptop
            print(f"  referee: could not read the exchange's funding history ({type(e).__name__})")
            return
        for who, mine in (("ours", sa), ("theirs", sb)):
            have = [t for t in mine if t in paid and mine[t] is not None]
            right = [t for t in have if abs(mine[t] - paid[t]) <= rules.RATE_TOL]
            print(f"  referee, {who}: rate in force equals the rate paid at {len(right)} of {len(have)} payments it has"
                  + ("" if len(right) == len(have) else ", not at " + ", ".join(utc(t // 60_000) for t in have if t not in right)))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", required=True, type=Path)
    ap.add_argument("--series", nargs="*", default=SERIES)
    ap.add_argument("--referee", action="store_true", help="ask Binance and Bybit what they paid at each payment")
    ap.add_argument("--ours", type=Path, help="our recording (fetch_ours.py's folder), for the Kraken message check")
    args = ap.parse_args()
    for s in args.series:
        explain(args.work.expanduser(), s, args.referee, args.ours.expanduser() if args.ours else None)


if __name__ == "__main__":
    main()
