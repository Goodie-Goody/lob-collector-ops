"""Three checks of what the second-recording write-up still assumes (added after the results, 1 Jan 2027).

* cadence: for one hour of one series, in each recording, book messages a second and rows a message
  (a message is one update id). Shows which stream each recorded: a 100 ms stream gives about 10
  messages a second. Binance's and Bybit's depth only, which carry the exchange's update ids.
* chain: Binance futures depth, each recording: the share of messages, in the order received, whose
  first_update_id (the exchange's pu) equals the previous message's last_update_id (u). Breaks are
  gaps in the recording, or faults in the conversion.
* trades: trades matched without the exchange's trade id, on (trade time, price, size, side), counted
  with repeats, over the whole window, from the comparison's own exports. For Bybit, where
  CryptoHFTData doesn't keep the trade id, so R2 was skipped; run on Binance too, where R2 matched by
  id, to see how this compares.

Only counts and shares are printed: no price, size or time from either recording.

    python checks.py cadence --ours ~/second-recording/ours --theirs ~/second-recording/theirs-raw \\
        --day 2026-12-19 --hour 12 --series binance_futures.BTCUSDT bybit_linear.ETHUSDT
    python checks.py chain --ours ~/second-recording/ours --theirs ~/second-recording/theirs-raw \\
        --day 2026-12-19 --hour 12 --series binance_futures.BTCUSDT
    python checks.py trades --work ~/second-recording/work --series bybit_linear.ETHUSDT binance_futures.BTCUSDT
"""
import argparse
import os
from datetime import date
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "4")
import polars as pl
from key_check import hour_rows
from run import read_trades

TRADE_KEY = ["trade_time", "price", "quantity", "is_buyer_maker"]


def messages(rows: pl.DataFrame) -> pl.DataFrame:
    """One row per message (update id), in the order received: its first id, time and row count."""
    if "last_update_id" not in rows.columns:
        raise SystemExit("no update ids in these files: cadence and chain need Binance or Bybit depth")
    return (rows.with_row_index("_at").group_by("last_update_id", maintain_order=True)
            .agg(pl.col("first_update_id").first() if "first_update_id" in rows.columns else pl.lit(None),
                 pl.col("exchange_ts").first(), pl.col("_at").first(), pl.len().alias("rows"))
            .sort("_at"))


def cadence(rows: pl.DataFrame) -> dict:
    m = messages(rows)
    if m.height < 2:                          # an hour with no book, or one message: nothing to time
        return {"messages": m.height, "per_second": None, "rows_median": None, "rows_p95": None,
                "ms_between_median": None}
    seconds = max((m["exchange_ts"].max() - m["exchange_ts"].min()) / 1000, 1)
    gaps = m["exchange_ts"].diff().drop_nulls()
    return {"messages": m.height, "per_second": m.height / seconds,
            "rows_median": m["rows"].median(), "rows_p95": m["rows"].quantile(0.95, "nearest"),
            "ms_between_median": gaps.median() if gaps.len() else None}


def chain(rows: pl.DataFrame) -> dict:
    """Messages whose first id links to the last id of the message received before them."""
    m = messages(rows)
    link = (m["first_update_id"] == m["last_update_id"].shift(1))[1:]
    return {"messages": m.height, "linked": int(link.sum()), "share": float(link.mean()) if link.len() else None}


def trades_match(a: pl.DataFrame, b: pl.DataFrame) -> dict:
    ca = a.group_by(TRADE_KEY).agg(pl.len().alias("na"))
    cb = b.group_by(TRADE_KEY).agg(pl.len().alias("nb"))
    both = ca.join(cb, on=TRADE_KEY).select(pl.min_horizontal("na", "nb").sum()).item() or 0
    return {"ours": a.height, "theirs": b.height, "both": both,
            "share_ours": both / max(a.height, 1), "share_theirs": both / max(b.height, 1)}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("check", choices=["cadence", "chain", "trades"])
    ap.add_argument("--ours", type=Path)
    ap.add_argument("--theirs", type=Path)
    ap.add_argument("--work", type=Path, help="the comparison's work folder (trades)")
    ap.add_argument("--day", type=date.fromisoformat, default=date(2026, 12, 19))
    ap.add_argument("--hour", type=int, default=12)
    ap.add_argument("--series", nargs="+", required=True)
    args = ap.parse_args()
    for s in args.series:
        print(f"## {s} ({args.check})")
        if args.check == "trades":
            if args.work is None:
                raise SystemExit("trades needs --work")
            c = trades_match(read_trades(args.work / "ours", s), read_trades(args.work / "theirs", s))
            print(f"  trades: ours {c['ours']}, theirs {c['theirs']}, matched on time, price, size and side "
                  f"{c['both']} ({c['share_ours']:.4%} of ours, {c['share_theirs']:.4%} of theirs)")
            continue
        if args.ours is None or args.theirs is None:
            raise SystemExit(f"{args.check} needs --ours and --theirs")
        for name, root in (("ours", args.ours), ("theirs", args.theirs)):
            rows = hour_rows(root, s, args.day, args.hour)
            if args.check == "cadence":
                c = cadence(rows)
                if c["per_second"] is None:
                    print(f"  {name}: {c['messages']} messages in the hour: too few to time")
                    continue
                print(f"  {name}: {c['messages']} messages, {c['per_second']:.1f} a second, median "
                      f"{c['ms_between_median']} ms apart; rows a message: median {c['rows_median']}, p95 {c['rows_p95']}")
            else:
                c = chain(rows)
                share = "none to link" if c["share"] is None else f"{c['share']:.4%}"
                print(f"  {name}: {c['messages']} messages, {c['linked']} link to the one before ({share})")


if __name__ == "__main__":
    main()
