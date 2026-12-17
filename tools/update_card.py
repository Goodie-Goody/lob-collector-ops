#!/usr/bin/env python3
"""Write the Hugging Face dataset card (README.md) for Goooddy/crypto-lob-stream.

Replaces the whole card. Run with --dry-run first to read it.

  ~/collector/venv/bin/python ~/ops/tools/update_card.py --dry-run
  ~/collector/venv/bin/python ~/ops/tools/update_card.py
"""
import argparse
import sys
from pathlib import Path



REPO = "Goooddy/crypto-lob-stream"
DICTIONARY = Path(__file__).resolve().parent.parent / "DATA_DICTIONARY.md"
TOKEN = Path.home() / "collector" / "hf_token"
CONTACT = "drkalugoodness@gmail.com"
HF = f"hf://datasets/{REPO}"


# crypto-lob-stream 0.11.0 adds trades.fill_count. Set this to the first UTC day recorded
# with 0.11.0 on the collector (None until the upgrade): trades then shows as two viewer
# subsets, one per column set, as liquidations does.
TRADES_FILL_COUNT_FROM = "2026-12-15"


def _day_globs(table, first, last_year=2029):
    """Globs for files of `table` on/after `first` and before it (YYYY-MM-DD)."""
    from calendar import monthrange
    y, m, d = map(int, first.split("-"))
    after = [f"v2/{table}/**/{y}-{m:02d}-{k:02d}.parquet" for k in range(d, monthrange(y, m)[1] + 1)]
    after += [f"v2/{table}/**/{y}-{k:02d}-*.parquet" for k in range(m + 1, 13)]
    after += [f"v2/{table}/**/{k}-*.parquet" for k in range(y + 1, last_year + 1)]
    before = [f"v2/{table}/**/{k}-*.parquet" for k in range(2020, y)]
    before += [f"v2/{table}/**/{y}-{k:02d}-*.parquet" for k in range(1, m)]
    before += [f"v2/{table}/**/{y}-{m:02d}-{k:02d}.parquet" for k in range(1, d)]
    return after, before


def _trades_configs():
    if not TRADES_FILL_COUNT_FROM:
        return '  - config_name: trades\n    data_files: "v2/trades/**/*.parquet"'
    after, before = _day_globs("trades", TRADES_FILL_COUNT_FROM)
    f = lambda xs: "\n".join(f'      - "{x}"' for x in xs)  # noqa: E731
    tag = TRADES_FILL_COUNT_FROM.replace("-", "_")
    return (f"  - config_name: trades\n    data_files:\n{f(after)}\n"
            f"  - config_name: trades_before_{tag}\n    data_files:\n{f(before)}")


RECORDERS = [
    # (period, recorder, what it means for the files)
    ("Jun to Aug 2026 (v1, top-level folders)", "the earlier v1 recorder",
     "Binance spot only; no exchange timestamps"),
    ("20 Aug to 30 Oct 2026", "crypto-lob-stream on Google Cloud: 0.9.0 from 21 Aug, 0.9.2 from 30 Aug",
     "exchange timestamps (`exchange_ts`); basic liquidation fields; no connection log. "
     "A file-overwrite bug, fixed in 0.9.2 (released 30 Aug), affects 20 to 29 Aug"),
    ("31 Oct to 6 Dec 2026", "recorder off", "no data"),
    ("7 to 11 Dec 2026", "crypto-lob-stream on Google Cloud: 0.9.2, then 0.9.3 from 7 Dec 14:16 UTC",
     "as above"),
    ("12 to 15 Dec 2026", "crypto-lob-stream 0.10.0 on Oracle Cloud",
     "adds the `connections` table, full liquidation fields and funding settlements"),
]


def _recorder_table():
    rows = ["| Period | Recorded with | Files |", "|---|---|---|"]
    rows += [f"| {a} | {b} | {c} |" for a, b, c in RECORDERS]
    if TRADES_FILL_COUNT_FROM:
        from datetime import date as _d
        pretty = _d.fromisoformat(TRADES_FILL_COUNT_FROM).strftime("%-d %b %Y")
        rows.append(f"| {pretty} to 17 Dec 2026 | crypto-lob-stream 0.11.0 with uvloop on Oracle Cloud | "
                    "adds `trades.fill_count` (exact OKX trade counts) |")
        rows.append("| 17 Dec 2026 onwards | crypto-lob-stream 0.12.0 on Oracle Cloud, 0.12.2 since later the same morning | Bybit linear funding up to once "
                    "a second (was about six rows a day); deeper books: Bybit linear 200 levels (was 50), Kraken 100 (was 25); "
                    "0.12.2 reconnects at once after a drop instead of after 5 s |")
    return "\n".join(rows)


RECORDER_TABLE = _recorder_table()
TRADES_CONFIGS = _trades_configs()
CARD = f"""---
pretty_name: Crypto LOB Stream (multi-exchange order books and trades)
license: cc-by-nc-sa-4.0
language: [en]
tags: [finance, cryptocurrency, market-microstructure, limit-order-book, high-frequency, time-series]
task_categories: [time-series-forecasting]
configs:
  - config_name: coverage
    data_files: "v2/coverage/summary.parquet"
    default: true
  - config_name: depth
    data_files: "v2/depth/**/*.parquet"
{TRADES_CONFIGS}
  - config_name: snapshots
    data_files: "v2/snapshots/**/*.parquet"
  - config_name: funding
    data_files: "v2/funding/**/*.parquet"
  - config_name: funding_settlements
    data_files: "v2/funding_settlements/**/*.parquet"
  - config_name: open_interest
    data_files: "v2/open_interest/**/*.parquet"
  - config_name: liquidations
    data_files:
      - "v2/liquidations/**/2026-12-1[2-9].parquet"
      - "v2/liquidations/**/2026-12-[23]?.parquet"
      - "v2/liquidations/**/202[7-9]-*.parquet"
  - config_name: liquidations_before_2026_12_12
    data_files:
      - "v2/liquidations/**/2026-0*.parquet"
      - "v2/liquidations/**/2026-1[01]-*.parquet"
      - "v2/liquidations/**/2026-12-0?.parquet"
      - "v2/liquidations/**/2026-12-1[01].parquet"
  - config_name: connections
    data_files: "v2/connections/**/*.parquet"
  - config_name: gaps
    data_files: "v2/gaps/**/*.parquet"
  - config_name: v1_trades_binance
    data_files: "trades/binance/**/*.parquet"
---

# Crypto LOB Stream

[![Downloads (30 days)](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fhuggingface.co%2Fapi%2Fdatasets%2FGoooddy%2Fcrypto-lob-stream&query=%24.downloads&label=downloads%20%2830%20days%29&logo=huggingface&color=yellow)](https://huggingface.co/datasets/Goooddy/crypto-lob-stream) [![Downloads (all time)](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fhuggingface.co%2Fapi%2Fdatasets%2FGoooddy%2Fcrypto-lob-stream%3Fexpand%255B%255D%3DdownloadsAllTime&query=%24.downloadsAllTime&label=downloads%20%28all%20time%29&logo=huggingface&color=yellow)](https://huggingface.co/datasets/Goooddy/crypto-lob-stream) [![DOI](https://img.shields.io/badge/DOI-10.57967%2Fhf%2F12530-blue)](https://doi.org/10.57967/hf/12530) [![Licence: CC BY-NC-SA 4.0](https://img.shields.io/badge/licence-CC%20BY--NC--SA%204.0-lightgrey)](https://creativecommons.org/licenses/by-nc-sa/4.0/) [![Recorded with crypto-lob-stream](https://img.shields.io/pypi/v/crypto-lob-stream?label=recorded%20with%20crypto-lob-stream)](https://pypi.org/project/crypto-lob-stream/) [![Package downloads](https://img.shields.io/pepy/dt/crypto-lob-stream?label=package%20downloads)](https://pepy.tech/projects/crypto-lob-stream)

Free, tick-level **order-book updates, full-book snapshots and trades** from five
cryptocurrency exchanges, recorded from their public websocket feeds and published
**every day**, with a **daily data-quality report** that lists every gap.

**Licence:** the data is **CC BY-NC-SA 4.0 (non-commercial use only)**. Only the recording *software* is MIT.

**Want ready-made features instead?** [Crypto LOB Features](https://huggingface.co/datasets/Goooddy/crypto-lob-stream-features)
has one-minute depth, order-flow, cost and volatility features built from this data.

> **Use `v2/`.** The top-level `depth/`, `snapshots/` and `trades/` folders are the older v1
> recording (Binance only, June to August 2026, partly overwritten by a bug); see the v1 section.

| | |
|---|---|
| Exchanges | Binance (spot, USDT-M futures), Bybit (spot, linear), OKX (spot, swap), Coinbase, Kraken |
| Series | 41 (BTC, ETH, SOL, XRP, DOGE on every spot venue, plus LINK, AVAX, DOT, LTC, ADA on some) |
| Detail | every order-book change (level 2) and every trade, millisecond timestamps |
| Size | about one billion order-book rows on a busy day (1.03 billion on 16 Dec 2026, about 6 GB) |
| Period | v2: 20 Aug 2026 onwards, a new day each night (no data 31 Oct to 6 Dec; see known incidents). v1: Binance only, Jun-Aug 2026 |
| Updates | daily at about 00:45 UTC |
| Format | Parquet (zstd), one file per series per UTC day |
| Recorded with | crypto-lob-stream, open source (MIT): [PyPI](https://pypi.org/project/crypto-lob-stream/), [GitHub](https://github.com/Goodie-Goody/crypto_lob_stream_pypi) |
| Licence | CC BY-NC-SA 4.0: free for non-commercial research and education |
| DOI | [10.57967/hf/12530](https://doi.org/10.57967/hf/12530) |

## Quick start

```python
import polars as pl

trades = pl.read_parquet("{HF}/v2/trades/binance/BTCUSDT/2026-12-14.parquet")
quality = pl.read_parquet("{HF}/v2/coverage/summary.parquet")   # every series, every day
```

**Rebuild the order book at any moment** (here Binance BTCUSDT at 12:00 UTC on 14 Dec):
start from the latest snapshot before that time, then apply the updates that came after it.

```python
from datetime import datetime, timezone
from crypto_lob_stream import BookReconstructor, DEFAULT_MAX_DEPTH   # pip install crypto-lob-stream

day = "{HF}/v2/{{}}/binance/BTCUSDT/2026-12-14.parquet"
snaps, depth = pl.read_parquet(day.format("snapshots")), pl.read_parquet(day.format("depth"))
at = int(datetime(2026, 12, 14, 12, tzinfo=timezone.utc).timestamp() * 1000)

t0 = snaps.filter(pl.col("timestamp_ms") <= at)["timestamp_ms"].max()     # latest snapshot
snap = snaps.filter(pl.col("timestamp_ms") == t0)
book = BookReconstructor(max_depth=DEFAULT_MAX_DEPTH["binance"], exchange="binance")
book.load_snapshot(snap.iter_rows(named=True))
book.apply_diffs(depth.filter((pl.col("last_update_id") > snap["last_update_id"].max())
                              & (pl.col("timestamp_ms") <= at)).iter_rows(named=True))
bids, asks = book.top(5)          # [(price, quantity), ...], best first
```

If the day has no snapshot before your time, take the last one from the previous day's file.
If a `gaps` row falls between the snapshot and your time, start from the snapshot that follows
it instead. On Coinbase and Kraken, select updates by `timestamp_ms` rather than update id.
Kraken drops levels beyond the recorded depth without saying so: use `max_depth=25` for days
before 17 Dec 2026 and 100 after it (see the data dictionary).

## Layout

Every column, its type, unit and when it is empty: **[DATA_DICTIONARY.md](https://huggingface.co/datasets/Goooddy/crypto-lob-stream/blob/main/DATA_DICTIONARY.md)**.

`v2/<table>/<exchange>/<asset>/<YYYY-MM-DD>.parquet`. Asset names follow each exchange
(`BTCUSDT`, `BTC-USDT`, `BTC-USDT-SWAP`, `BTC-USD`, `BTC/USD`).

* **`trades`**, one row per trade: `timestamp_ms`, `exchange_ts`, `exchange`, `asset`,
  `trade_id`, `price`, `quantity`, `buyer_maker`; once the collector runs crypto-lob-stream
  0.11.0 also `fill_count` (OKX can merge the fills of one taker order at one price into one
  message; this says how many; empty on other exchanges)
* **`depth`**, one row per changed price level: `timestamp_ms`, `exchange_ts`, `exchange`,
  `asset`, `side`, `price`, `quantity` (0 = level removed), `first_update_id`, `last_update_id`
* **`snapshots`**, one row per price level of a full book: `timestamp_ms`, `exchange`, `asset`,
  `side`, `price`, `quantity`, `last_update_id`
* **`gaps`**, one row per detected sequence break: `timestamp_ms`, `expected_update_id`,
  `received_update_id`, `gap_size`
* **`connections`** (from 12 Dec 2026), one row per connect or disconnect: `timestamp_ms`,
  `feed`, `event`, `detail`
* **Futures only:** `funding` (mark price, funding rate, next funding time), `funding_settlements`,
  `open_interest`, `liquidations`. From 12 Dec 2026 `liquidations` adds `order_type`,
  `time_in_force`, `order_status`, `avg_price`, `last_filled_qty`, `filled_qty_cum` (so the
  viewer shows two subsets, one per column set).
  **`liquidations.side` follows each exchange:** the liquidation order's side on Binance and OKX
  (`sell` = a long was liquidated), the liquidated position's side on Bybit (`buy` = a long was
  liquidated); see the data dictionary.

**Units.** Times are integers, milliseconds since 1970-01-01 UTC. `price` is in the quote
currency (USDT or USD). `quantity` is as the exchange sends it: the base asset (e.g. BTC) on
spot markets and Binance and Bybit futures, but **contracts** on OKX swaps (see OKX's contract
size for each instrument). `side` is `bid` or `ask`; `buyer_maker` is true when the seller
was the aggressor.

`timestamp_ms` is when we received the message (UTC, ms); `exchange_ts` is the exchange's
own time. Rows are in arrival order. Binance, Bybit and OKX carry real update ids, so a lost
message shows up as a `gaps` row followed by a fresh snapshot. Coinbase and Kraken ids are
ordering keys only.

## Data quality

Each day has `v2/coverage/<YYYY-MM-DD>.csv`, and `v2/coverage/summary.csv` (also as `summary.parquet`) collects them all.
For every order-book series, measured on the exchange's own clock:

| Column | Meaning |
|---|---|
| `available_pct`, `outages`, `longest_outage_s` | **real gaps**: the stream broke and came back with a fresh snapshot, a sequence gap or a reconnect, or went silent for 5+ min (from 17 Dec 2026 also breaks of 1 to 2 s; shorter ones are only in `connections`) |
| `quiet_s` | seconds when the book did not change, so the exchange sent nothing (**not missing**) |
| `delay_p99_s`, `delay_max_s` | delivery delay, `timestamp_ms` - `exchange_ts`, in seconds: its 99th percentile over the day (estimated from an even sample of up to 2,000 messages per file) and its exact maximum. Late is not lost. |

**Checking a download.** Every day has `v2/manifests/<YYYY-MM-DD>.csv`, listing each file of
that day with its size, row count and SHA-256, and the same hashes in `<YYYY-MM-DD>.sha256`.
The hashes are checked against the ones Hugging Face stores before a day counts as uploaded.
With the command-line tool, from the folder you downloaded into:

```bash
huggingface-cli download {REPO} --repo-type dataset --local-dir crypto-lob-stream \\
    --include "v2/*/*/*/2026-12-15.parquet" "v2/manifests/2026-12-15.sha256"
cd crypto-lob-stream && sha256sum -c v2/manifests/2026-12-15.sha256
```

Or in Python:

```python
import hashlib, polars as pl
from huggingface_hub import hf_hub_download
man = pl.read_csv("{HF}/v2/manifests/2026-12-15.csv")
for path, sha in man.select("path", "sha256").iter_rows():
    with open(hf_hub_download("{REPO}", path, repo_type="dataset"), "rb") as fh:
        assert hashlib.file_digest(fh, "sha256").hexdigest() == sha, path
```

The checksums show that a copy is intact. To be sure you have exactly the files someone else
used, download (and cite) a fixed revision: its commit hash pins every file in it.

A typical day: 99.9%+ available, with outages of a few seconds when an exchange drops the
connection (OKX about three times a day). Nothing is patched or filled in.

**Known incidents**
* Before 17 Dec 2026, `funding` for `bybit_linear` has only about six rows a day: the recorder dropped Bybit's partial updates (fixed in crypto-lob-stream 0.12.0). Its other tables are complete.
* 12 Dec 2026 ~17:45 to 13 Dec 02:39 UTC: Bybit spot not recorded (a subscription limit, fixed).
* Series added on 12 Dec 2026 start that evening; their earlier days are partial.
* No v2 data for 31 Oct to 6 Dec 2026 (the recorder was off).
* No v2 data for 15 and 16 Sep 2026 (the recorder was down); 17 Sep starts late in the day.
* 9 to 11 Dec 2026: only the nine spot series BTC, ETH and SOL on Binance, Bybit and OKX were recorded (trades, books and snapshots); every other series has no data on those days.
* 20 to 29 Aug 2026: the earlier recorder was unstable; most days are empty or a few minutes long.

## Independent validation (8 to 13 Dec 2026)

To check that this capture represents the market correctly, six days of it were compared,
minute by minute, with a second, independently recorded archive of the same feeds
(CryptoHFTData). Both were pushed through the same order-book rebuild and feature code,
and the pass rules were written down on 11 Dec 2026, before any December data were
computed. Nine series: BTC, ETH and SOL spot on Binance, Bybit and OKX; 8,640 one-minute
bars each.

| Check | Result |
|---|---|
| Coverage | the same 8,640 minutes known in both sources on every series (0 in only one) |
| Rebuilt book: 2-bp depth per minute | rank correlation 0.9991 to 0.9999; median difference 0, all nine series |
| Trades per minute | rank correlation 0.992 to 0.9996 on seven series; OKX ETH 0.986 and OKX SOL 0.935, because OKX merges the fills of one taker order into one message (recorded in `fill_count` from 15 Dec 2026) |
| Liquidity-stress events | all 11 events matched within 2 minutes, both ways |
| A forecasting model's warning scores | rank correlation 0.9995 to 0.9999 (Binance, Bybit) and 0.954 to 0.984 (OKX); warnings agree on 99.8 to 100% of minutes |

During the 4 Dec 2026 crash, minutes where 2-bp depth fell to zero appear identically in
both sources, minute for minute.

What this does and does not show: it tests the rebuilt order book through depth within
2 bps of the mid and the trade flow at one-minute resolution. It does not compare every
price level or every individual message, and it covers six days and three exchanges
(Coinbase, Kraken and the futures markets were not compared). Method, rules and full
results: [MAIC repository](https://github.com/Goodie-Goody/maic/tree/v2/docs/results/source_check),
with the pre-registration in
[`FRESH_DAYS_DESIGN.md`](https://github.com/Goodie-Goody/maic/blob/v2/docs/results/FRESH_DAYS_DESIGN.md).

## Which recorder made which files

Columns were added as the recorder improved, so what a file contains depends on when it
was recorded:

{RECORDER_TABLE}

## v1 (Binance BTC, ETH, SOL; June to August 2026)

The original files at the top level (`depth/`, `snapshots/`, `trades/`, monthly) are kept as
they were. A file-naming bug overwrote part of them: about 93% of June, 88% of July and 52% of
August survives. On 5 July 2026 recording paused for 43 minutes; treat it as a hard reset.
Use v2 for new work.

## Source, licence and takedown

Recorded from the **public market-data streams** of Binance, Bybit, OKX, Coinbase and Kraken by
an independent researcher. **Not affiliated with, endorsed by or provided by any exchange.** The
exchanges and their licensors own their market data. It is shared **free of charge for
non-commercial research and education only**, under CC BY-NC-SA 4.0, with attribution to the
exchange each file comes from. Do not sell it or use it to offer a paid data service.
The CC BY-NC-SA 4.0 licence covers this compilation: the recording, processing, file layout
and quality reports. It does not grant any rights the exchanges hold in their underlying
market data.

**Takedown:** if you represent an exchange or other rights holder and want any data removed,
email **{CONTACT}**. It will be taken down promptly, no questions asked.

## Citation

```bibtex
@misc{{kalu2026cryptolobstream,
  author       = {{Kalu, Goodness Chibueze}},
  title        = {{Crypto LOB Stream: daily multi-exchange order-book and trade data}},
  year         = {{2026}},
  publisher    = {{Hugging Face}},
  doi          = {{10.57967/hf/12530}},
  url          = {{https://huggingface.co/datasets/{REPO}}}
}}
```

The DOI was minted on 17 Dec 2026 at revision `414ed79` (all data to 16 Dec 2026) and opens this page,
which keeps growing every day. An older DOI, 10.57967/hf/9645, belongs to an early Binance-only version
of this dataset; please cite the new one. To pin exactly what you used, also give the date range, or the commit
you downloaded (`revision=` in `huggingface_hub` / `datasets`).

Questions and corrections: {CONTACT}, or open a discussion on this page.
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    if a.dry_run:
        print(CARD)
        return
    from huggingface_hub import HfApi
    token = TOKEN.read_text().strip()
    from huggingface_hub import CommitOperationAdd
    ops = [CommitOperationAdd("README.md", CARD.encode())]
    if DICTIONARY.exists():
        ops.append(CommitOperationAdd("DATA_DICTIONARY.md", DICTIONARY.read_bytes()))
    HfApi(token=token).create_commit(REPO, operations=ops, repo_type="dataset",
                                     commit_message="Dataset card and data dictionary for v2")
    print("dataset card updated" + (" (with DATA_DICTIONARY.md)" if DICTIONARY.exists() else ""))


if __name__ == "__main__":
    sys.exit(main())
