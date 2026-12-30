"""compare/rules.py: each pass rule of docs/SECOND_RECORDING.md, on made-up data with a known answer.
For every rule: an exact copy passes "close", a known amount of damage lands on the level the page
fixes for it, and swapping the two recordings changes no number."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pl = pytest.importorskip("polars")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "compare"))
import rules  # noqa: E402

T0 = datetime(2026, 12, 18, tzinfo=timezone.utc)
M0 = int(T0.timestamp() * 1000) // 60_000            # the first minute's key
N = 600                                              # ten hours of minutes


def _feats(n=N, depth=None, spread=None, valid=None, oi=None, oi_age=None):
    import random
    rnd = random.Random(1)
    depth = depth or [100 + rnd.random() * 50 + (i % 37) for i in range(n)]
    return pl.DataFrame({
        "time": [T0 + timedelta(minutes=i + 1) for i in range(n)],       # labelled by the minute's end
        "qc_book_valid_frac": valid or [1.0] * n,
        "book_depth_2bps_min": depth,
        "book_spread_bps_last": spread or [0.1 + (i % 3) * 0.1 for i in range(n)],   # 1-3 ticks at 10,000
        "mid_last": [10_000.0] * n,
        "oi_base": oi or [5_000 + (i * 7919) % 400 for i in range(n)],
        "qc_oi_age_s": oi_age or [5.0] * n,
    }).with_columns(pl.col("time").dt.cast_time_unit("ms"))


def _both(fa, fb):
    return rules.known_minutes(fa, fb)["both"]


def _swap_same(rule, a, b, *args):
    """The rule gives the same numbers whichever recording comes first."""
    r1, r2 = rule(a, b, *args), rule(b, a, *args)
    flip = {k.replace("_a", "_X").replace("_b", "_a").replace("_X", "_b"): v for k, v in r2["values"].items()}
    return r1, flip


# ── which minutes are known ──────────────────────────────────────────────────────────────────────────

def test_a_minute_is_known_when_its_book_is_valid_for_90_percent_and_keyed_by_its_start():
    f = _feats(n=4, valid=[1.0, 0.9, 0.89, 0.95])
    k = rules.known_minutes(f, _feats(n=4, valid=[1.0, 1.0, 1.0, 0.0]))
    assert k["a"] == {M0, M0 + 1, M0 + 3} and k["b"] == {M0, M0 + 1, M0 + 2}
    assert k["both"] == {M0, M0 + 1} and k["only_a_share"] == k["only_b_share"] == 0.25


def test_the_relative_difference_is_symmetric_and_zero_for_two_zeros():
    df = pl.DataFrame({"a": [0.0, 1.0, 3.0], "b": [0.0, 3.0, 1.0]})
    got = df.select(rules.rel_diff(pl.col("a"), pl.col("b")).alias("d"))["d"].to_list()
    assert got == [0.0, 1.0, 1.0]                    # |1-3| / 2 both ways


# ── R1 ───────────────────────────────────────────────────────────────────────────────────────────────

def test_r1_a_copy_is_close_and_a_3_percent_difference_is_sound():
    fa = _feats()
    assert rules.r1_depth(fa, fa, _both(fa, fa))["level"] == "close"
    fb = fa.with_columns(pl.col("book_depth_2bps_min") * 1.03)
    r = rules.r1_depth(fa, fb, _both(fa, fb))
    assert r["level"] == "sound" and r["values"]["median_rel_diff"] == pytest.approx(0.03 / 1.015)


def test_r1_uses_only_minutes_known_in_both():
    fa = _feats()
    bad = [1.0] * 300 + [0.5] * 300                  # B's last 300 minutes aren't known
    fb = _feats(valid=bad).with_columns(
        pl.when(pl.int_range(pl.len()) >= 300).then(1e9).otherwise(pl.col("book_depth_2bps_min")).alias("book_depth_2bps_min"))
    r = rules.r1_depth(fa, fb, _both(fa, fb))
    assert r["level"] == "close" and r["values"]["minutes"] == 300


def test_r1_unrelated_depths_fail():
    fa = _feats()
    fb = fa.with_columns(pl.col("book_depth_2bps_min").reverse())
    assert rules.r1_depth(fa, fb, _both(fa, fb))["level"] == "fail"


# ── R2 ───────────────────────────────────────────────────────────────────────────────────────────────

def _trades(n=2000, every_ms=10_000):
    t0 = M0 * 60_000
    return pl.DataFrame({"trade_time": [t0 + i * every_ms for i in range(n)],
                         "price": [100.0 + i % 7 for i in range(n)], "quantity": [0.1 + i % 3 for i in range(n)],
                         "is_buyer_maker": [i % 2 == 0 for i in range(n)], "trade_id": list(range(1, n + 1))})


def test_r2_levels_by_the_share_each_source_has_of_the_others():
    fa = _feats()
    both = _both(fa, fa)
    t = _trades()
    assert rules.r2_trades(t, t, both)["level"] == "close"
    lost_1 = t.filter(pl.col("trade_id") % 1000 != 0)              # 2 of 2000 lost: 99.9%
    assert rules.r2_trades(t, lost_1, both)["level"] == "close"
    lost_10 = t.filter(pl.col("trade_id") % 200 != 0)              # 10 lost: 99.5%
    r, flip = _swap_same(rules.r2_trades, t, lost_10, both)
    assert r["level"] == "sound" and r["values"] == flip
    lost_50 = t.filter(pl.col("trade_id") % 40 != 0)               # 50 lost: 97.5%
    assert rules.r2_trades(t, lost_50, both)["level"] == "fail"


def test_r2_a_trade_with_the_same_id_but_another_size_or_side_is_not_matched():
    both = _both(_feats(), _feats())
    t = _trades()
    other = t.with_columns(pl.when(pl.col("trade_id") <= 30).then(pl.col("quantity") + 1).otherwise(pl.col("quantity")),
                           pl.when(pl.col("trade_id").is_between(31, 60)).then(~pl.col("is_buyer_maker"))
                           .otherwise(pl.col("is_buyer_maker")))
    r = rules.r2_trades(t, other, both)
    assert r["values"]["matched"] == 2000 - 60 and r["level"] == "fail"


def test_r2_is_skipped_without_trade_ids():
    both = _both(_feats(), _feats())
    no_ids = _trades().with_columns(pl.lit(0).alias("trade_id"))
    assert rules.r2_trades(_trades(), no_ids, both)["level"] == "skipped"


# ── R3 ───────────────────────────────────────────────────────────────────────────────────────────────

def test_r3_counts_by_exchange_time_over_the_shared_minutes():
    fa = _feats()
    both = _both(fa, fa)
    import random
    rnd = random.Random(3)
    t0 = M0 * 60_000
    times = sorted(t0 + rnd.randrange(N * 60_000) for _ in range(20_000))
    t = pl.DataFrame({"trade_time": times, "quantity": [1.0] * len(times)})
    assert rules.r3_trade_minutes(t, t, both)["level"] == "close"
    sizes = t.with_columns(pl.col("quantity") * 1.005)            # 0.5% more size every minute
    r, flip = _swap_same(rules.r3_trade_minutes, t, sizes, both)
    assert r["level"] == "sound" and r["values"] == flip
    jumbled = t.with_columns(((pl.col("trade_time") + 37 * 60_000 - t0) % (N * 60_000) + t0).alias("trade_time"))
    assert rules.r3_trade_minutes(t, jumbled, both)["level"] == "fail"


# ── R4 ───────────────────────────────────────────────────────────────────────────────────────────────

def test_r4_compares_spreads_as_prices_in_ticks():
    fa = _feats()
    both = _both(fa, fa)
    assert rules.r4_spread(fa, fa, both, tick=0.1)["level"] == "close"
    # 10% of minutes one tick wider (0.1 bp of 10,000 is 0.1): same 90%, all within a tick -> sound
    fb = fa.with_columns(pl.when(pl.int_range(pl.len()) % 10 == 0).then(pl.col("book_spread_bps_last") + 0.1)
                         .otherwise(pl.col("book_spread_bps_last")))
    r = rules.r4_spread(fa, fb, both, tick=0.1)
    assert r["level"] == "sound" and r["values"]["same_share"] == pytest.approx(0.9)
    two = fa.with_columns(pl.when(pl.int_range(pl.len()) % 10 == 0).then(pl.col("book_spread_bps_last") + 0.2)
                          .otherwise(pl.col("book_spread_bps_last")))
    assert rules.r4_spread(fa, two, both, tick=0.1)["level"] == "fail"           # 10% two ticks out


# ── R5 ───────────────────────────────────────────────────────────────────────────────────────────────

def _funding(hours=24, every_s=1, rate=lambda i: 1e-4 + (i // 3600) * 1e-6):
    t0 = M0 * 60_000
    n = hours * 3600 // every_s
    return pl.DataFrame({"exchange_ts": [t0 + i * every_s * 1000 for i in range(n)],
                         "funding_rate": [rate(i * every_s) for i in range(n)]})


def test_r5_rates_and_settlements():
    f = _funding()
    start, end = M0 * 60_000, M0 * 60_000 + 24 * 3_600_000
    both = set(range(M0, M0 + 24 * 60))
    r = rules.r5_funding(f, f, both, start, end)
    assert r["level"] == "close" and r["values"]["settlements"] == 3              # 00, 08 and 16 UTC
    # B down from 07:58 to 08:02: the 08:00 settlement is missed, one allowed -> sound
    down = f.filter(~pl.col("exchange_ts").is_between(start + 8 * 3_600_000 - 120_000, start + 8 * 3_600_000 + 120_000))
    r = rules.r5_funding(f, down, both, start, end)
    assert r["level"] == "sound" and r["values"]["settlements_missed"] == 1
    off = f.with_columns(pl.col("funding_rate") + 2e-8)
    assert rules.r5_funding(f, off, both, start, end)["level"] == "fail"           # every rate 2e-8 out


def test_a_settlement_is_the_last_rate_before_the_payment_time():
    start = M0 * 60_000
    f = pl.DataFrame({"exchange_ts": [start + 8 * 3_600_000 - 2000, start + 8 * 3_600_000 - 1, start + 8 * 3_600_000],
                      "funding_rate": [1.0, 2.0, 3.0]})
    s = rules.settlements(f, start, start + 24 * 3_600_000)
    assert s[start + 8 * 3_600_000] == 2.0
    assert start not in s and s[start + 24 * 3_600_000] is None    # the window's own 00:00 isn't one; none fresh at 24:00


# ── R6 ───────────────────────────────────────────────────────────────────────────────────────────────

def test_r6_uses_only_fresh_values_in_both():
    fa = _feats()
    both = _both(fa, fa)
    assert rules.r6_open_interest(fa, fa, both)["level"] == "close"
    fb = fa.with_columns(pl.col("oi_base") * 1.003)
    assert rules.r6_open_interest(fa, fb, both)["level"] == "sound"
    stale = [5.0] * 300 + [61.0] * 300                       # the last 300 minutes too old in B
    fc = _feats(oi_age=stale).with_columns(
        pl.when(pl.int_range(pl.len()) >= 300).then(1.0).otherwise(pl.col("oi_base")).alias("oi_base"))
    r = rules.r6_open_interest(fa, fc, both)
    assert r["level"] == "close" and r["values"]["minutes"] == 300


# ── R7 ───────────────────────────────────────────────────────────────────────────────────────────────

def _liqs(n=100, shift_ms=0):
    t0 = M0 * 60_000
    return pl.DataFrame({"exchange_ts": [t0 + i * 60_000 + shift_ms for i in range(n)],
                         "position": ["long" if i % 2 else "short" for i in range(n)],
                         "price": [100.0 + i for i in range(n)], "quantity": [1.0 + i % 4 for i in range(n)]})


def test_r7_matches_side_price_size_within_a_second_or_two():
    both = set(range(M0, M0 + N))
    a = _liqs()
    assert rules.r7_liquidations(a, a, both)["level"] == "close"
    late = _liqs(shift_ms=1500)                                 # 1.5 s late: within 2 s, not 1
    r, flip = _swap_same(rules.r7_liquidations, a, late, both)
    assert r["level"] == "sound" and r["values"] == flip
    assert rules.r7_liquidations(a, _liqs(shift_ms=2500), both)["level"] == "fail"
    sides = a.with_columns(pl.when(pl.col("position") == "long").then(pl.lit("short")).otherwise(pl.lit("long")).alias("position"))
    assert rules.r7_liquidations(a, sides, both)["level"] == "fail"


def test_r7_one_liquidation_is_matched_once():
    both = set(range(M0, M0 + N))
    a = _liqs(n=1)
    two = pl.concat([a, a])
    r = rules.r7_liquidations(two, a, both)
    assert r["values"]["share_a_in_b_1s"] == 0.5 and r["values"]["share_b_in_a_1s"] == 1.0


def test_r7_is_skipped_when_neither_has_one_and_fails_when_only_one_has():
    both = set(range(M0, M0 + N))
    empty = _liqs(n=0)
    assert rules.r7_liquidations(empty, empty, both)["level"] == "skipped"
    assert rules.r7_liquidations(_liqs(), empty, both)["level"] == "fail"


# ── verdict ──────────────────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("levels,says", [
    (["close", "close", "skipped"], "agrees closely"),
    (["close", "sound"], "agrees"),
    (["close", "fail"], "partly"),
    (["fail", "fail", "skipped"], "disagrees"),
    (["skipped"], "no rule applies"),
])
def test_the_verdict(levels, says):
    assert rules.verdict([{"level": lv} for lv in levels]) == says


def test_r4_turns_basis_points_into_price_with_each_minutes_mid():
    """At a mid of 50,000, 0.1 bp is 0.5 in price: one tick when the tick is 0.5. Compared in basis
    points it would look like a fifth of a tick."""
    fa = _feats().with_columns(pl.lit(50_000.0).alias("mid_last"))
    both = _both(fa, fa)
    wider = fa.with_columns(pl.col("book_spread_bps_last") + 0.1)
    r = rules.r4_spread(fa, wider, both, tick=0.5)
    assert r["values"]["same_share"] == 0.0 and r["values"]["within_1_tick_share"] == 1.0 and r["level"] == "sound"


def test_r5_two_missed_settlements_fail():
    f = _funding()
    start, end = M0 * 60_000, M0 * 60_000 + 24 * 3_600_000
    both = set(range(M0, M0 + 24 * 60))
    down = f
    for h in (8, 16):
        down = down.filter(~pl.col("exchange_ts").is_between(start + h * 3_600_000 - 120_000, start + h * 3_600_000 + 120_000))
    r = rules.r5_funding(f, down, both, start, end)
    assert r["values"]["settlements_missed"] == 2 and r["level"] == "fail"


def test_r7_counts_the_same_matches_whichever_source_comes_first():
    """CodeRabbit's probe: A at 0 and 2000 ms, B at 1800 and 3800 ms, all alike. Matching A's first
    to the nearest B would leave one each way unmatched in one direction only; both directions get 2."""
    both = set(range(M0, M0 + N))
    t0 = M0 * 60_000

    def liqs(times):
        return pl.DataFrame({"exchange_ts": [t0 + t for t in times], "position": ["long"] * len(times),
                             "price": [100.0] * len(times), "quantity": [1.0] * len(times)})
    a, b = liqs([0, 2000]), liqs([1800, 3800])
    assert rules._match_liqs(a, b, 2000) == rules._match_liqs(b, a, 2000) == 2
    late, early = liqs([5000]), liqs([0, 4000])                              # the first B is too early for any A
    assert rules._match_liqs(late, early, 2000) == rules._match_liqs(early, late, 2000) == 1
    ab, ba = rules.r7_liquidations(a, b, both), rules.r7_liquidations(b, a, both)
    assert ab["level"] == ba["level"] and ab["values"]["share_a_in_b_2s"] == ba["values"]["share_b_in_a_2s"] == 1.0



def test_r7_matching_finds_the_most_matches_there_are():
    """Against a brute force over every one-to-one pairing, on small random cases with near prices."""
    import itertools
    import random
    rnd = random.Random(7)

    def liqs(n):
        return pl.DataFrame({"exchange_ts": [rnd.randrange(0, 6000) for _ in range(n)],
                             "position": [rnd.choice(["long", "short"]) for _ in range(n)],
                             "price": [rnd.choice([100.0, 100.0 * (1 + 5e-10), 101.0]) for _ in range(n)],
                             "quantity": [1.0] * n})

    def brute(a, b, w):
        ra, rb = a.rows(named=True), b.rows(named=True)
        def ok(x, y):
            return (x["position"] == y["position"] and abs(x["exchange_ts"] - y["exchange_ts"]) <= w
                    and abs(x["price"] - y["price"]) <= rules.SAME_REL * max(x["price"], y["price"]))
        best = 0
        for perm in itertools.permutations(range(len(rb)), min(len(ra), len(rb))):
            best = max(best, sum(ok(ra[i], rb[k]) for i, k in enumerate(perm)))
        if len(ra) > len(rb):
            return max(best, brute(b, a, w))
        return best
    for _ in range(150):
        a, b = liqs(rnd.randrange(0, 6)), liqs(rnd.randrange(0, 6))
        assert rules._match_liqs(a, b, 2000) == rules._match_liqs(b, a, 2000) == brute(a, b, 2000)

