"""The pass rules of docs/SECOND_RECORDING.md, R1 to R7, and the verdict per series.

Each rule takes the two recordings' data for one series (A and B; which is which doesn't change any
number, because every difference is symmetric) and the minutes known in both, and returns:

    {"rule": "R1", "level": "close" | "sound" | "fail" | "skipped", "values": {...}, "note": "..."}

"values" are the measured numbers, published next to the verdict. Nothing here reads files or knows
which source is which; compare/run.py does that.

Minutes are keyed by their start, in ms since 1970 divided by 60,000. The features' "time" is the
end of each minute (the feature build labels a bar by its end), so a feature row's minute is
time - 1 minute.
"""
from __future__ import annotations

import polars as pl

KNOWN_FRAC = 0.9                 # a minute is known if its book is valid for at least 90% of it
OI_AGE_S = 60                    # R6: both values no older than 60 s
RATE_TOL = 1e-8                  # R5
SETTLE_AGE_S = 60                # R5: a settlement is missed if the last rate before it is older
FUNDING_HOURS = (0, 8, 16)       # R5: payment times, UTC
LIQ_S = {"close": 1, "sound": 2}  # R7: matched within ±1 s / ±2 s
SAME_REL = 1e-9                  # prices and sizes are the same if they differ by less than this

LEVELS = ("close", "sound")


def minute_of_features(feats: pl.DataFrame) -> pl.Expr:
    return (pl.col("time").dt.epoch("ms") // 60_000 - 1).alias("minute")


def known_minutes(feats_a: pl.DataFrame, feats_b: pl.DataFrame) -> dict:
    """Minutes known in A, in B, and in both; and the shares known in only one."""
    def known(f):
        return set(f.filter(pl.col("qc_book_valid_frac") >= KNOWN_FRAC).select(minute_of_features(f))["minute"])
    a, b = known(feats_a), known(feats_b)
    every = a | b
    return {"a": a, "b": b, "both": a & b,
            "only_a_share": len(a - b) / len(every) if every else 0.0,
            "only_b_share": len(b - a) / len(every) if every else 0.0}


def rel_diff(a: pl.Expr, b: pl.Expr) -> pl.Expr:
    """|a - b| over the mean of a and b; 0 when both are 0."""
    mean = (a + b) / 2
    return pl.when((a == 0) & (b == 0)).then(0.0).otherwise((a - b).abs() / mean.abs())


def _pair(feats_a, feats_b, column, both, extra=()):
    cols = [column, *extra]
    fa = feats_a.select(minute_of_features(feats_a), *cols)
    fb = feats_b.select(minute_of_features(feats_b), *cols)
    return (fa.join(fb, on="minute", suffix="_b").filter(pl.col("minute").is_in(list(both)))
            .drop_nulls([column, f"{column}_b"]))


def _spearman(df, a, b):
    if df.height < 3:
        return None
    r = df.select(pl.corr(a, b, method="spearman")).item()
    return None if r is None or r != r else float(r)


def _level(checks: dict) -> str:
    """checks: level -> bool, for "close" and "sound". The highest level met, or "fail"."""
    for lv in LEVELS:
        if checks[lv]:
            return lv
    return "fail"


def _result(rule, level, values, note=""):
    return {"rule": rule, "level": level, "values": values, "note": note}


# ── R1: 2-bp depth ───────────────────────────────────────────────────────────────────────────────────

def r1_depth(feats_a, feats_b, both) -> dict:
    df = _pair(feats_a, feats_b, "book_depth_2bps_min", both)
    if df.height < 3:
        return _result("R1", "skipped", {"minutes": df.height}, "too few minutes known in both")
    rho = _spearman(df, "book_depth_2bps_min", "book_depth_2bps_min_b")
    mard = df.select(rel_diff(pl.col("book_depth_2bps_min"), pl.col("book_depth_2bps_min_b")).median()).item()
    v = {"minutes": df.height, "spearman": rho, "median_rel_diff": mard}
    ok = lambda r, m: rho is not None and rho >= r and mard <= m  # noqa: E731
    return _result("R1", _level({"close": ok(0.99, 0.01), "sound": ok(0.95, 0.05)}), v)


# ── R2: trades matched by trade id ───────────────────────────────────────────────────────────────────

def _in_minutes(df, time_col, both):
    if not df.height:
        return df
    return df.filter((pl.col(time_col) // 60_000).is_in(list(both)))


def _same(a: pl.Expr, b: pl.Expr) -> pl.Expr:
    return (a - b).abs() <= SAME_REL * pl.max_horizontal(a.abs(), b.abs())


def r2_trades(trades_a, trades_b, both) -> dict:
    """Each source's share of trades (in the shared minutes) that the other has: same trade id,
    price, size and side."""
    cols = ["trade_id", "price", "quantity", "is_buyer_maker"]
    a = _in_minutes(trades_a, "trade_time", both).filter(pl.col("trade_id").is_not_null() & (pl.col("trade_id") != 0))
    b = _in_minutes(trades_b, "trade_time", both).filter(pl.col("trade_id").is_not_null() & (pl.col("trade_id") != 0))
    if not a.height or not b.height:
        return _result("R2", "skipped", {"trades_a": a.height, "trades_b": b.height},
                       "a source has no trade ids in the shared minutes")
    j = a.select(cols).join(b.select(cols), on="trade_id", suffix="_b").filter(
        _same(pl.col("price"), pl.col("price_b")) & _same(pl.col("quantity"), pl.col("quantity_b"))
        & (pl.col("is_buyer_maker") == pl.col("is_buyer_maker_b")))
    matched = j["trade_id"].n_unique()
    share_a, share_b = matched / a["trade_id"].n_unique(), matched / b["trade_id"].n_unique()
    v = {"trades_a": a.height, "trades_b": b.height, "matched": matched, "share_a_in_b": share_a, "share_b_in_a": share_b}
    low = min(share_a, share_b)
    return _result("R2", _level({"close": low >= 0.999, "sound": low >= 0.99}), v)


# ── R3: trade count and size per minute, by exchange time ────────────────────────────────────────────

def r3_trade_minutes(trades_a, trades_b, both) -> dict:
    minutes = pl.DataFrame({"minute": sorted(both)}, schema={"minute": pl.Int64})
    if minutes.height < 3:
        return _result("R3", "skipped", {"minutes": minutes.height}, "too few minutes known in both")

    def per_minute(t):
        return (t.with_columns((pl.col("trade_time") // 60_000).alias("minute"))
                .group_by("minute").agg(pl.len().alias("n"), pl.col("quantity").sum().alias("size")))
    df = (minutes.join(per_minute(trades_a), on="minute", how="left")
          .join(per_minute(trades_b), on="minute", how="left", suffix="_b").fill_null(0))
    rho = _spearman(df, "n", "n_b")
    mard = df.select(rel_diff(pl.col("size"), pl.col("size_b")).median()).item()
    v = {"minutes": df.height, "count_spearman": rho, "size_median_rel_diff": mard}
    ok = lambda r, m: rho is not None and rho >= r and mard <= m  # noqa: E731
    return _result("R3", _level({"close": ok(0.999, 0.001), "sound": ok(0.99, 0.01)}), v,
                   "" if rho is not None else "the count's correlation is undefined: a constant count")


# ── R4: spread at each minute's end, in ticks ────────────────────────────────────────────────────────

def r4_spread(feats_a, feats_b, both, tick: float) -> dict:
    df = _pair(feats_a, feats_b, "book_spread_bps_last", both, extra=("mid_last",)).drop_nulls(["mid_last", "mid_last_b"])
    if not df.height:
        return _result("R4", "skipped", {"minutes": 0}, "no minute known in both")
    ticks = ((pl.col("book_spread_bps_last") * pl.col("mid_last")
              - pl.col("book_spread_bps_last_b") * pl.col("mid_last_b")).abs() / 10_000 / tick)
    d = df.select(ticks.alias("t"))["t"]
    same = float((d < 0.5).mean())
    within = float((d <= 1 + 1e-9).mean())
    v = {"minutes": df.height, "tick": tick, "same_share": same, "within_1_tick_share": within}
    return _result("R4", _level({"close": same >= 0.95 and within >= 0.99, "sound": within >= 0.95}), v)


# ── R5: funding ──────────────────────────────────────────────────────────────────────────────────────

def settlements(funding: pl.DataFrame, start_ms: int, end_ms: int) -> dict:
    """{payment time (ms): rate in force}: the last rate published before each payment time, by the
    exchange's time; None where that rate is older than SETTLE_AGE_S (the source missed it). Payment
    times after start up to and including end: the one at start needs a rate from before the window."""
    f = funding.filter(pl.col("funding_rate").is_not_null()).sort("exchange_ts")
    out = {}
    t = start_ms - start_ms % 3_600_000
    while t <= end_ms:
        if (t // 3_600_000) % 24 in FUNDING_HOURS and t > start_ms:
            before = f.filter((pl.col("exchange_ts") < t) & (pl.col("exchange_ts") >= t - SETTLE_AGE_S * 1000))
            out[t] = float(before["funding_rate"][-1]) if before.height else None
        t += 3_600_000
    return out


def r5_funding(funding_a, funding_b, both, start_ms: int, end_ms: int) -> dict:
    if not funding_a.height or not funding_b.height:
        return _result("R5", "skipped", {"updates_a": funding_a.height, "updates_b": funding_b.height},
                       "a source has no funding data")
    cols = ["exchange_ts", "funding_rate"]
    a = _in_minutes(funding_a, "exchange_ts", both).select(cols).unique("exchange_ts", keep="last")
    b = _in_minutes(funding_b, "exchange_ts", both).select(cols).unique("exchange_ts", keep="last")
    j = a.join(b, on="exchange_ts", suffix="_b").drop_nulls()
    worst = j.select((pl.col("funding_rate") - pl.col("funding_rate_b")).abs().max()).item() if j.height else None
    rates_ok = j.height > 0 and worst <= RATE_TOL
    sa, sb = settlements(funding_a, start_ms, end_ms), settlements(funding_b, start_ms, end_ms)
    missed = sum(1 for t in sa if sa[t] is None or sb[t] is None or abs(sa[t] - sb[t]) > RATE_TOL)
    v = {"rates_compared": j.height, "max_rate_diff": worst, "settlements": len(sa), "settlements_missed": missed}
    return _result("R5", _level({"close": rates_ok and missed == 0, "sound": rates_ok and missed <= 1}), v)


# ── R6: open interest in coins ───────────────────────────────────────────────────────────────────────

def r6_open_interest(feats_a, feats_b, both) -> dict:
    df = _pair(feats_a, feats_b, "oi_base", both, extra=("qc_oi_age_s",)).filter(
        (pl.col("qc_oi_age_s") <= OI_AGE_S) & (pl.col("qc_oi_age_s_b") <= OI_AGE_S))
    if df.height < 3:
        return _result("R6", "skipped", {"minutes": df.height}, "too few minutes with fresh open interest in both")
    rho = _spearman(df, "oi_base", "oi_base_b")
    mard = df.select(rel_diff(pl.col("oi_base"), pl.col("oi_base_b")).median()).item()
    v = {"minutes": df.height, "spearman": rho, "median_rel_diff": mard}
    ok = lambda r, m: rho is not None and rho >= r and mard <= m  # noqa: E731
    return _result("R6", _level({"close": ok(0.995, 0.001), "sound": ok(0.99, 0.005)}), v)


# ── R7: liquidations ─────────────────────────────────────────────────────────────────────────────────

def _match_liqs(a: pl.DataFrame, b: pl.DataFrame, within_ms: int) -> int:
    """The largest number of one-to-one matches: same position side, price and size within SAME_REL
    of the larger, exchange times within within_ms. A maximum matching (Hopcroft-Karp), so the count
    is the same whichever source is A."""
    import bisect
    from collections import deque

    def close(x, y):
        return abs(x - y) <= SAME_REL * max(abs(x), abs(y))
    ra = a.select("position", "price", "quantity", "exchange_ts").rows()
    rb = sorted(b.select("exchange_ts", "position", "price", "quantity").rows())
    tb = [r[0] for r in rb]
    adj = []
    for pos, price, qty, t in ra:
        lo, hi = bisect.bisect_left(tb, t - within_ms), bisect.bisect_right(tb, t + within_ms)
        adj.append([k for k in range(lo, hi)
                    if rb[k][1] == pos and close(rb[k][2], price) and close(rb[k][3], qty)])
    INF = float("inf")
    match_a, match_b = [-1] * len(ra), [-1] * len(rb)
    n = 0
    while True:
        dist, q = [INF] * len(ra), deque()
        for u in range(len(ra)):
            if match_a[u] == -1:
                dist[u] = 0
                q.append(u)
        found = False
        while q:
            u = q.popleft()
            for v in adj[u]:
                w = match_b[v]
                if w == -1:
                    found = True
                elif dist[w] == INF:
                    dist[w] = dist[u] + 1
                    q.append(w)
        if not found:
            return n
        for root in range(len(ra)):                   # augment along shortest paths, without recursion
            if match_a[root] != -1:
                continue
            stack, it = [root], {root: iter(adj[root])}
            path = []
            while stack:
                u = stack[-1]
                for v in it[u]:
                    w = match_b[v]
                    if w == -1:
                        path.append((u, v))
                        for uu, vv in path:
                            match_a[uu], match_b[vv] = vv, uu
                        n += 1
                        stack = []
                        break
                    if dist[w] == dist[u] + 1:
                        path.append((u, v))
                        stack.append(w)
                        it[w] = iter(adj[w])
                        break
                else:
                    dist[u] = INF                     # dead end for this phase
                    stack.pop()
                    if path:
                        path.pop()


def r7_liquidations(liq_a, liq_b, both) -> dict:
    a = _in_minutes(liq_a, "exchange_ts", both)
    b = _in_minutes(liq_b, "exchange_ts", both)
    if not a.height and not b.height:
        return _result("R7", "skipped", {"liquidations_a": 0, "liquidations_b": 0},
                       "neither source has a liquidation in the shared minutes")
    v = {"liquidations_a": a.height, "liquidations_b": b.height}
    checks = {}
    for lv, s in LIQ_S.items():
        m = _match_liqs(a, b, s * 1000) if a.height and b.height else 0
        share_a, share_b = (m / a.height if a.height else 0.0), (m / b.height if b.height else 0.0)
        v[f"share_a_in_b_{s}s"], v[f"share_b_in_a_{s}s"] = share_a, share_b
        checks[lv] = min(share_a, share_b) >= (0.98 if lv == "close" else 0.90)
    return _result("R7", _level(checks), v)


# ── verdict ──────────────────────────────────────────────────────────────────────────────────────────

def verdict(results: list[dict]) -> str:
    """agrees closely / agrees / partly / disagrees, from the rules that apply (skipped ones don't)."""
    levels = [r["level"] for r in results if r["level"] != "skipped"]
    if not levels:
        return "no rule applies"
    if all(lv == "close" for lv in levels):
        return "agrees closely"
    if all(lv in LEVELS for lv in levels):
        return "agrees"
    if any(lv in LEVELS for lv in levels):
        return "partly"
    return "disagrees"
