"""Where the two recordings differ, for the rules that failed: times and counts only, no prices, sizes or
other recorded values, so the output can be shared (SECOND_RECORDING.md: only comparison numbers are).

    cd compare; python explain.py --work ~/second-recording/work

For each series: the stretches of minutes whose book only one source knows; the minutes where 2-bp depth
(R1) or the spread (R4) is missing on one side or differs by more than the rule's "sound" allowance; and
for perpetuals, each funding payment either source missed (R5) and how many published rates differ.

Then, under "added after the results", checks that were not in the rules (31 Dec 2026), which explain
the verdicts without changing them:

* R5 counting only payments where both sources have a rate in the minute before;
* with --referee, the rate the exchange says it paid at each payment, from its public funding history:
  how far each source's rate in force is from it, and at payments where the sources differ, which is
  closer (the rate streamed before a payment is the exchange's running estimate, so neither need equal
  the rate paid);
* how often each book reaches 2 bps (qc_book_depth_2bps_coverage), and how well order-flow imbalance
  from the best 1, 5 and 10 levels agrees, which both books cover whatever their depth;
* for R1, in which direction depth differs: a source that saw more brief dips would be lower in nearly
  every minute that differs, a random disagreement in about half;
* with --ours, the minute boundary: how many of the minutes whose depth (R1) or spread (R4) differs had
  a book update in the last 25 or 100 ms before the minute ended, by the exchange's time, against the
  other minutes. (Written 31 Dec to test whether each recorder's receive time cut the minute. It
  doesn't: the features place the book by the exchange's time. The Kraken result it found came from
  to_raw.py taking CryptoHFTData's receive time for Kraken's, fixed 1 Jan 2027: SECOND_RECORDING.md.)
"""
import argparse
import json
import os
import statistics
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")      # more stalled on reading a big day (31 Dec 2026)
import polars as pl  # noqa: E402

import rules  # noqa: E402
from fetch_ours import VENUES  # noqa: E402
from run import END, PERPS, SERIES, START, days, read_feats, read_perp  # noqa: E402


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


def _epoch_day(d) -> int:
    """Days since 1 Jan 1970, as minute // 1440 gives for a minute number."""
    return d.toordinal() - 719163


def near_minute_end(ours: Path, series: str, ms: int) -> tuple[set, set]:
    """Minutes (minute numbers, by the exchange's time) with a book update in their last `ms` ms,
    from our recording's depth files, read a day and one column at a time; and the days read (as
    day numbers since 1970), so minutes of days without a file aren't taken as checked. Stops if
    the series' folder doesn't exist: a wrong --ours would otherwise read as no late updates."""
    venue, asset = series.split(".")
    base = asset[: -len("USDT")] if asset.endswith("USDT") else asset[:-3]
    folder = ours / "depth" / venue / VENUES[venue][0](base)
    if not folder.is_dir():
        raise SystemExit(f"no depth folder {folder}: is --ours our recording (fetch_ours.py's folder)?")
    out, read = set(), set()
    for d in days(START, END):
        f = folder / f"{d}.parquet"
        if f.exists():
            t = pl.read_parquet(f, columns=["exchange_ts"]).drop_nulls()
            out |= set(t.filter(pl.col("exchange_ts") % 60_000 >= 60_000 - ms)
                       .select(pl.col("exchange_ts") // 60_000)["exchange_ts"].to_list())
            read.add(_epoch_day(d))
    return out, read


def boundary(label: str, differs: set, others: set, near: set, ms: int, read: set | None = None):
    """Share of the minutes that differ, and of the others, with a late update; only minutes of
    days whose depth file was read count, and the days not read are said."""
    if read is not None:
        differs = {m for m in differs if m // 1440 in read}
        others = {m for m in others if m // 1440 in read}
    if not differs:
        print(f"  {label}: no minutes differ on the days read"); return
    a = len(differs & near) / len(differs)
    b = len(others & near) / len(others) if others else float("nan")
    print(f"  {label}: update in the last {ms} ms in {a:.0%} of the {len(differs)} minutes that differ, "
          f"{b:.0%} of the {len(others)} others")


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
        if far.height:
            lower = float((far["book_depth_2bps_min"] < far["book_depth_2bps_min_b"]).mean())
            ratio = (d["book_depth_2bps_min"] / d["book_depth_2bps_min_b"]).median()
            print(f"  R1 depth: of the {far.height} minutes differing by over 5%, ours is lower in {lower:.0%}; "
                  f"median ours/theirs over all {d.height} minutes {ratio:.4f}")
        if ours is not None:
            spread_wide = set(s.filter((pl.col("book_spread_bps_last") * pl.col("mid_last")
                                        - pl.col("book_spread_bps_last_b") * pl.col("mid_last_b")).abs()
                                       / pl.col("mid_last") > 1e-9)["minute"].to_list())
            depth_far = set(far["minute"].to_list())
            for ms in (25, 100):
                near, read = near_minute_end(ours, series, ms)
                if ms == 25:
                    gone = [str(x) for x in days(START, END) if _epoch_day(x) not in read]
                    print(f"  minute boundary: depth files read for {len(read)} days"
                          + (f"; none for {', '.join(gone)} (their minutes not counted)" if gone else ""))
                boundary("R4 spread", spread_wide, set(s["minute"].to_list()) - spread_wide, near, ms, read)
                boundary("R1 depth", depth_far, set(d["minute"].to_list()) - depth_far, near, ms, read)
    if series.split(".")[0] not in PERPS:
        extra()
        return
    lo = int(datetime(START.year, START.month, START.day, tzinfo=timezone.utc).timestamp() * 1000)
    hi = int(datetime(END.year, END.month, END.day, tzinfo=timezone.utc).timestamp() * 1000) + 86_400_000
    ua, ub = read_perp(work / "ours", series, "funding"), read_perp(work / "theirs", series, "funding")
    missing = [who for who, f in (("ours", ua), ("theirs", ub)) if not f.height or "funding_rate" not in f.columns]
    if missing:                                   # as R5 does: skipped, and the book checks still run
        print(f"  R5 not checked: no funding data in {' or '.join(missing)}")
        extra()
        return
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
            off = sorted(abs(mine[t] - paid[t]) for t in mine if t in paid and mine[t] is not None)
            if off:
                print(f"  referee, {who}: {len(off)} payments; rate in force off the rate paid by a median "
                      f"{statistics.median(off):.1e}, at most {off[-1]:.1e}")
            else:
                print(f"  referee, {who}: no payment of it is in the exchange's history: not checked")
        differ = [t for t in sa if sa[t] is not None and sb.get(t) is not None and abs(sa[t] - sb[t]) > rules.RATE_TOL]
        split = [t for t in differ if t in paid]
        if not differ:
            print("  referee: the sources differ at no payment")
        elif not split:
            print(f"  referee: the sources differ at {len(differ)} payments, none in the exchange's history: not checked")
        else:
            ours_closer = sum(abs(sa[t] - paid[t]) < abs(sb[t] - paid[t]) for t in split)
            theirs_closer = sum(abs(sb[t] - paid[t]) < abs(sa[t] - paid[t]) for t in split)
            print(f"  referee: the sources differ at {len(differ)} payments, {len(split)} in the exchange's history; "
                  f"ours closer to the rate paid at {ours_closer}, theirs at {theirs_closer}")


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
