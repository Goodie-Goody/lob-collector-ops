---
pretty_name: Crypto LOB Features (one-minute order-book and trade features)
license: cc-by-nc-sa-4.0
language: [en]
tags: [finance, cryptocurrency, market-microstructure, limit-order-book, order-flow-imbalance, liquidity, features, time-series]
task_categories: [time-series-forecasting, tabular-regression]
configs:
  - config_name: spot
    data_files: "spot/**/*.parquet"
    default: true
  - config_name: perpetuals
    data_files: "perpetuals/**/*.parquet"
  - config_name: quality
    data_files: "quality/*.parquet"
---

# Crypto LOB Features

Ready-to-use **one-minute features** built from full order books and every trade: depth, spread,
order-flow imbalance, trading cost, volatility, price impact and, for perpetuals, funding, open
interest and liquidations. Five exchanges, up to 41 series, a new day every night, with a quality
flag for every minute.

They are computed from [Crypto LOB Stream](https://huggingface.co/datasets/Goooddy/crypto-lob-stream)
(the raw tick data, free as well) with the open-source package
[crypto-lob-stream](https://github.com/Goodie-Goody/crypto_lob_stream_pypi), so every number can be
rebuilt and checked.

| | |
|---|---|
| Spot | Binance, Bybit, OKX, Coinbase, Kraken: 142 columns |
| Perpetuals | Binance USDT-M, Bybit linear, OKX swap: the same 142 plus 24 for funding, open interest and liquidations |
| Coins | BTC, ETH, SOL on every feed; XRP and DOGE on every spot exchange; LINK, AVAX, DOT, LTC and ADA on some |
| Period | from 16 Dec 2026, updated nightly; earlier days (30 Aug to 30 Oct and 7 to 15 Dec 2026) are being added, newest first |
| Format | Parquet, one file per series per UTC day, always 1,440 rows |
| Licence | CC BY-NC-SA 4.0: free for non-commercial research and education |

## Quick start

```python
import polars as pl

btc = pl.read_parquet("hf://datasets/Goooddy/crypto-lob-stream-features/spot/binance/BTCUSDT/*.parquet")
good = btc.filter((pl.col("qc_book_valid_frac") >= 0.9) & (pl.col("qc_book_outage_s") == 0) & pl.col("qc_trades_warm"))
```

Files are `spot/<exchange>/<SYMBOL>/<YYYY-MM-DD>.parquet` and `perpetuals/<exchange>/<SYMBOL>/...`,
with symbols written without separators (`BTCUSDT`, `BTCUSD`).

## Reading a row

* **`time` is the END of the minute (UTC).** A row stamped 12:05 uses only data from before 12:05,
  so it can be used to predict what happens from 12:05 on. Quality columns (`qc_`) are the
  exception: `qc_book_outage_s` is worked out once an outage is over. Use them to select rows, not as
  model inputs.
* `{w}` in a name is a window in seconds ending at `time`: 60, 300 or 900.
* "quote" means USDT (USD on Coinbase and Kraken). Other sizes are in coins; OKX contracts are already converted.
* **Empty means unknown**, never zero: the book was not valid, the window was not full yet, or the recorded
  book did not reach far enough.
* There is no target column. Make your own from later rows, and split by time.

## Know before you use it

* **Two different OFIs.** `OFI_{w}s` is the imbalance of trades. `ofi_book_*` is the imbalance of changes in the
  book, which is what most papers call OFI.
* **Outages on Binance, Bybit and OKX spot.** When the connection drops, the last known book stands still until the
  reconnect. On these three, the depth, spread and `book_imbalance_2bps` columns, `mid_last` and `qc_book_valid_frac` keep
  counting that frozen book, because they follow the rules of an earlier study. `qc_book_outage_s` shows the seconds
  affected: keep minutes where it is 0. On every other feed those seconds are already left out.
* **`eff_spread_bps` is not a fee-like cost.** Books arrive in batches (every 100 ms on Binance), so on coins with a
  one-tick spread it mostly measures how far the price moved since the last book update.
* **Bybit perpetuals before 17 Dec 2026:** `funding_rate` is mostly empty, and BTC depth within 2 bps is almost never
  known (50 price levels were recorded; 200 since).
* **Kraken before 17 Dec 2026:** depth within 2 bps is known about three quarters of the time on BTC (25 levels; 100 since).
* **Days that do not exist:** 15 and 16 Sep, and 31 Oct to 6 Dec 2026 (the recorder was off). 30 Aug starts at 15:10 UTC
  and 17 Sep late in the day. 9 to 11 Dec has only BTC, ETH and SOL spot on Binance, Bybit and OKX, and the series added
  on 12 Dec start that evening. Bybit spot is missing from 17:45 UTC on 12 Dec to 02:39 on 13 Dec. Minutes without data are empty rows.
* **OKX** sends no mark price. **Binance** sends at most one liquidation per symbol per second, so its totals are a lower bound.
* Order-flow columns depend on how often an exchange sends its book, so compare them across exchanges with care.

## Columns

**Order book**

| Columns | Meaning |
|---|---|
| `book_depth_{1,2,5,10,25}bps_{mean,min,last}` | value of all orders within that distance of the mid, both sides, sampled every second |
| `{bid,ask}_depth_{2,5,10}bps_{mean,min}` | the same for each side |
| `book_spread_bps_{mean,max,last}` | bid-ask spread |
| `book_imbalance_2bps_{mean,last}`, `imb_l{1,5,10}_{mean,last}` | (bid - ask) / (bid + ask) within 2 bps, and over the best 1, 5 and 10 price levels |
| `microprice_dev_bps_{mean,last}` | size-weighted best price against the mid |
| `ofi_book_l{1,5,10}_quote`, `ofi_book_l{1,5,10}_{w}s` | **order-book** order-flow imbalance ([Cont, Kukanov & Stoikov](https://doi.org/10.1093/jjfinec/nbt003)) over the best 1, 5, 10 levels: for the minute, and per window divided by the average size of those levels |
| `{bid,ask}_{added,removed}_quote` | size added to and removed from the best 10 levels. Removed = cancelled **or** traded |
| `slip_{buy,sell}_{10,100,500}k_bps_{mean,max}` | cost against the mid of a market order worth 10k, 100k or 500k |
| `mid_open`, `mid_high`, `mid_low`, `mid_last`, `mid_ret_{w}s` | mid price, and its log change |
| `jump_share_{300,900}s` | share of price variance that came in jumps |

**Trades**

| Columns | Meaning |
|---|---|
| `volume`, `quote_volume`, `v_buy`, `v_sell`, `n_buy`, `n_sell`, `sv_bar` | size and number of trades; buy = the buyer was the aggressor; `sv_bar` = buys - sells |
| `close`, `ret_bar`, `VWAP_{w}s`, `VWAP_dev_{w}s` | last trade price, its log return, volume-weighted price and the distance from it |
| `OFI_{w}s`, `TCI_{w}s` | imbalance of **trades**, by size and by count |
| `intensity_{w}s`, `trade_gap_cv_{w}s` | trades per second; burstiness (about 1 when trades arrive at random) |
| `RV_{w}s` | realised volatility from trade-to-trade returns |
| `ILLIQ_{w}s`, `Kyle_lambda_{300,900}s` | price movement per unit of volume; slope of returns on signed volume |
| `size_HHI_{w}s` | concentration of trade sizes (1 = one trade made all the volume) |
| `eff_spread_bps`, `eff_spread_bps_{w}s` | twice the distance of trades from the mid just before them |
| `sum_sq_qty`, `sum_sq_r`, `sum_abs_r` | per-minute sums the windows are built from |

**Perpetuals only**

| Columns | Meaning |
|---|---|
| `funding_rate`, `mark_price`, `mark_dev_bps` | latest predicted funding rate and mark price, and the mark against the last trade |
| `oi_base`, `oi_quote`, `oi_chg_{w}s` | open interest, and its log change |
| `liq_{long,short}_{quote,n}`, `liq_{long,short}_quote_{w}s`, `liq_share_{w}s` | value and number of long and short **positions** liquidated; liquidated value as a share of traded value |

**Quality**

| Columns | Meaning |
|---|---|
| `qc_book_valid_frac`, `qc_book_outage_s` | share of the minute with a complete, in-sequence book; seconds lost to a recording outage. **Check both** (see outages, above) |
| `qc_trades_present`, `qc_trades_warm` | trades were recorded; the longest window is full |
| `qc_book_depth_{k}bps_coverage`, `qc_slip_{n}k_coverage` | share of the minute in which the recorded book reached far enough |
| `qc_book_crossed_frac`, `qc_mid_trade_gap_bps`, `qc_book_reach_bps_min`, `qc_book_snapshot_age_min` | further checks on the rebuilt book |
| `qc_funding_age_s`, `qc_oi_age_s`, `qc_liq_known` | age of the futures values used; the liquidation feed was alive, so zero means none |

`quality/<YYYY-MM-DD>.csv` (and the same as `.parquet`) sums up each series and day. A series is left out of a day if its book was
never valid, was crossed more than 1% of the time, or sat too far from the trades; the report says so.

## How it was checked

* BTC on all eight feeds, 13 Dec 2026: no crossed books, the median mid within about 0.01 bps of the last trade, and minute
  returns correlated 0.98 to 0.99 with Binance spot.
* For BTC, ETH and SOL spot on Binance, Bybit and OKX, features from this recorder were compared with an independent
  recording of the same markets over six days: 2-bp depth had a rank correlation of at least 0.999. See
  [the raw dataset's card](https://huggingface.co/datasets/Goooddy/crypto-lob-stream). The perpetuals, Coinbase and
  Kraken have **not** been compared with a second recording.
* The code is tested against slow reference versions of each formula, and every uploaded file is checked against its hash.

## Source, licence and takedown

Derived from the **public market-data streams** of Binance, Bybit, OKX, Coinbase and Kraken by an independent
researcher. **Not affiliated with, endorsed by or provided by any exchange.** The exchanges and their licensors own their
market data. Shared **free of charge for non-commercial research and education only**, under CC BY-NC-SA 4.0, with
attribution. Do not sell it or use it to offer a paid data service. Nothing here is investment advice.

**Takedown:** if you represent an exchange or other rights holder and want any data removed, email
**drkalugoodness@gmail.com**. It will be taken down promptly, no questions asked.

## Citation

```bibtex
@misc{kalu2026cryptolobfeatures,
  author       = {Kalu, Goodness Chibueze},
  title        = {Crypto LOB Features: one-minute order-book and trade features from five exchanges},
  year         = {2026},
  publisher    = {Hugging Face},
  url          = {https://huggingface.co/datasets/Goooddy/crypto-lob-stream-features}
}
```

Questions and corrections: drkalugoodness@gmail.com, or open a discussion on this page.
