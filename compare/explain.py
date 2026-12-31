"""Where the two recordings differ, for the rules that failed: times and counts only, no prices, sizes or
other recorded values, so the output can be shared (SECOND_RECORDING.md: only comparison numbers are).

    cd compare; python explain.py --work ~/second-recording/work

For each series: the stretches of minutes whose book only one source knows; the minutes where 2-bp depth
(R1) or the spread (R4) is missing on one side or differs by more than the rule's "sound" allowance; and
for perpetuals, each funding payment either source missed (R5) and how many published rates differ.
"""
import argparse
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


def explain(work: Path, series: str):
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

    if series.split(".")[0] not in PERPS:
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


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--work", required=True, type=Path)
    ap.add_argument("--series", nargs="*", default=SERIES)
    args = ap.parse_args()
    for s in args.series:
        explain(args.work.expanduser(), s)


if __name__ == "__main__":
    main()
