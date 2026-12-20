---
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
  - config_name: trades
    data_files:
      - "v2/trades/**/2026-12-1[5-9].parquet"
      - "v2/trades/**/2026-12-[23]?.parquet"
      - "v2/trades/**/202[7-9]-*.parquet"
  - config_name: trades_before_2026_12_15
    data_files:
      - "v2/trades/**/2026-0*.parquet"
      - "v2/trades/**/2026-1[01]-*.parquet"
      - "v2/trades/**/2026-12-0?.parquet"
      - "v2/trades/**/2026-12-1[0-4].parquet"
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

Free, tick-level **order books and trades** from Binance, Bybit, OKX, Coinbase and Kraken, with funding, open interest
and liquidations for three perpetual-futures markets. A new day is added every night, with a quality report.

**Prefer ready-made numbers?** [Crypto LOB Features](https://huggingface.co/datasets/Goooddy/crypto-lob-stream-features)
has one row per minute: depth, spread, order flow, trading cost and volatility, built from this data.

* **Series:** 41. BTC, ETH and SOL on every market; XRP and DOGE on every spot exchange; LINK, AVAX, DOT, LTC and ADA on some
* **Detail:** every order-book change and every trade, in milliseconds; about one billion book rows a day
* **Period:** 20 Aug 2026 to today, with [some missing days](#missing-days)
* **Format:** Parquet, one file per series per day (UTC)
* **Licence:** CC BY-NC-SA 4.0, free for non-commercial research and education
* **Recorded with:** [crypto-lob-stream](https://github.com/Goodie-Goody/crypto_lob_stream_pypi), open source

## Quick start

```python
import polars as pl

trades = pl.read_parquet("hf://datasets/Goooddy/crypto-lob-stream/v2/trades/binance/BTCUSDT/2026-12-14.parquet")
```

**The order book at any moment**, here 12:00 UTC: take the last snapshot before it, then apply the changes since.

```python
from datetime import datetime, timezone
from crypto_lob_stream import BookReconstructor, DEFAULT_MAX_DEPTH   # pip install crypto-lob-stream

day = "hf://datasets/Goooddy/crypto-lob-stream/v2/{}/binance/BTCUSDT/2026-12-14.parquet"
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

Coinbase and Kraken need one small change, described in the [data dictionary](https://huggingface.co/datasets/Goooddy/crypto-lob-stream/blob/main/DATA_DICTIONARY.md#rebuilding-a-book).

## What is in it

Files are `v2/<table>/<exchange>/<asset>/<YYYY-MM-DD>.parquet`. **Use only `v2/`**: the folders beside it are an older,
partly damaged recording.

* `trades`: a trade
* `depth`: a price level that changed, with its new total size (0 = removed)
* `snapshots`: a price level of a full order book, taken when the recorder connects
* `checkpoints`: the same, once an hour (since December 2026)
* `gaps`: a break in the message sequence
* `connections`: a connect or disconnect
* `maintenance`: maintenance announced by Kraken or OKX (since December 2026)
* `funding`, `funding_settlements`, `open_interest`, `liquidations`: futures only
* `coverage`: the quality report, one row per series and day

Every column is explained in the **[data dictionary](https://huggingface.co/datasets/Goooddy/crypto-lob-stream/blob/main/DATA_DICTIONARY.md)**. Three things are easy to get wrong:

* `timestamp_ms` is when we received the message; `exchange_ts` is the exchange's own time.
* Sizes on OKX perpetuals are in contracts. Everywhere else they are in coins.
* `liquidations.side` is `sell` when a long was liquidated on Binance and OKX, but `buy` on Bybit.

## Missing days

* **20 to 29 Aug 2026:** mostly empty
* **15 and 16 Sep 2026:** no data
* **31 Oct to 6 Dec 2026:** no data
* **9 to 11 Dec 2026:** only BTC, ETH and SOL spot on Binance, Bybit and OKX
* **Before 17 Dec 2026:** hardly any Bybit funding rates

## Quality

On a normal day each book is available about 99.9% of the time, a little less on days when the recorder is updated.
`coverage` shows every outage. Nothing is filled in.

BTC, ETH and SOL spot on Binance, Bybit and OKX were compared with a second, independent recording for six days in
December 2026: the rebuilt depth had a rank correlation of at least 0.999
([method and results](https://github.com/Goodie-Goody/maic/tree/v2/docs/results/source_check)). The futures markets,
Coinbase and Kraken have not been compared yet.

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
email **drkalugoodness@gmail.com**. It will be taken down promptly, no questions asked.

## Citation

```bibtex
@misc{kalu2026cryptolobstream,
  author       = {Kalu, Goodness Chibueze},
  title        = {Crypto LOB Stream: daily multi-exchange order-book and trade data},
  year         = {2026},
  publisher    = {Hugging Face},
  doi          = {10.57967/hf/12530},
  url          = {https://huggingface.co/datasets/Goooddy/crypto-lob-stream}
}
```

This page grows every day. To pin exactly what you used, give the dates and the commit you downloaded (`revision=`).
Please don't cite the older DOI 10.57967/hf/9645, which belongs to an early Binance-only version.

Questions and corrections: drkalugoodness@gmail.com, or open a discussion on this page.
