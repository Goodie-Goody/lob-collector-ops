---
pretty_name: Crypto LOB Features (one-minute order-book and trade features)
license: cc-by-nc-sa-4.0
language: [en]
tags: [finance, cryptocurrency, market-microstructure, limit-order-book, order-flow-imbalance, liquidity, features, time-series]
task_categories: [time-series-forecasting, tabular-regression]
configs:
  - config_name: preview
    data_files: "spot/binance/BTCUSDT/2026-12-21.parquet"
    default: true
  - config_name: spot
    data_files: "spot/**/*.parquet"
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
[crypto-lob-stream](https://github.com/Goodie-Goody/crypto-lob-stream), so every number can be
rebuilt and checked.

* **Spot:** Binance, Bybit, OKX, Coinbase and Kraken, 143 columns
* **Perpetuals:** Binance USDT-M, Bybit linear and OKX swap, the same 143 plus 24 for funding, open interest and liquidations
* **Coins:** BTC, ETH and SOL on every feed; XRP and DOGE on every spot exchange; LINK, AVAX, DOT, LTC and ADA on some
* **Period:** 30 Aug 2026 to today, a new day every night, with [some missing days](#know-before-you-use-it)
* **Format:** Parquet, one file per series per UTC day, always 1,440 rows
* **Viewer:** opens on one full day (Binance BTC/USDT, 21 Dec 2026); pick `spot`, `perpetuals` or `quality` above it for everything
* **Licence:** CC BY-NC-SA 4.0, free for non-commercial research and education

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

* **Keep minutes where `qc_book_outage_s` is 0**, as in the example above. During an outage, book columns keep the
  last known book until the silence has lasted a minute (what a live system would have seen), then are empty. On Binance,
  Bybit and OKX spot, the columns shared with the MAIC study keep the last known book throughout.
  `qc_book_outage_s` itself is only known afterwards, so don't feed it to a model: use `book_age_s` for that.
* **There are two order-flow imbalances.** `OFI_*` is the imbalance of trades. `ofi_book_*` is the imbalance of changes
  in the book, which is what most papers mean.
* **Before 17 Dec 2026**, Bybit perpetuals have hardly any funding rates, and BTC depth within 2 bps is often unknown on
  Bybit perpetuals and Kraken, where fewer price levels were recorded.
* **Missing days:** 15 and 16 Sep, and 31 Oct to 6 Dec 2026. 9 to 11 Dec has only BTC, ETH and SOL spot on Binance, Bybit
  and OKX. A minute without data is an empty row.

## Columns

**Order book**

* `book_depth_{k}bps_{mean,min,last}`: value of all orders within `k` bps of the mid (1, 2, 5, 10 or 25), both sides, sampled every second
* `{bid,ask}_depth_{2,5,10}bps_{mean,min}`: the same for each side
* `book_spread_bps_{mean,max,last}`: bid-ask spread
* `book_imbalance_2bps_{mean,last}`, `imb_l{1,5,10}_{mean,last}`: (bid - ask) / (bid + ask) within 2 bps, and over the best 1, 5 and 10 price levels
* `microprice_dev_bps_{mean,last}`: size-weighted best price against the mid
* `ofi_book_l{1,5,10}_quote`, `ofi_book_l{1,5,10}_{w}s`: **order-book** order-flow imbalance ([Cont, Kukanov & Stoikov](https://doi.org/10.1093/jjfinec/nbt003)) over the best 1, 5, 10 levels: for the minute, and per window divided by the average size of those levels
* `{bid,ask}_{added,removed}_quote`: size added to and removed from the best 10 levels. Removed = cancelled **or** traded
* `slip_{buy,sell}_{n}k_bps_{mean,max}`: cost against the mid of a market order worth `n` thousand (10, 100 or 500)
* `mid_open`, `mid_high`, `mid_low`, `mid_last`, `mid_ret_{w}s`: mid price, and its log change
* `jump_share_{300,900}s`: share of price variance that came in jumps

**Trades**

* `volume`, `quote_volume`, `v_buy`, `v_sell`, `n_buy`, `n_sell`, `sv_bar`: size and number of trades; buy = the buyer was the aggressor; `sv_bar` = buys - sells
* `close`, `ret_bar`, `VWAP_{w}s`, `VWAP_dev_{w}s`: last trade price, its log return, volume-weighted price and the distance from it
* `OFI_{w}s`, `TCI_{w}s`: imbalance of **trades**, by size and by count
* `intensity_{w}s`, `trade_gap_cv_{w}s`: trades per second; burstiness (about 1 when trades arrive at random)
* `RV_{w}s`: realised volatility from trade-to-trade returns
* `ILLIQ_{w}s`, `Kyle_lambda_{300,900}s`: price movement per unit of volume; slope of returns on signed volume
* `size_HHI_{w}s`: concentration of trade sizes (1 = one trade made all the volume)
* `eff_spread_bps`, `eff_spread_bps_{w}s`: twice the distance of trades from the mid just before them. With books sent every 100 ms, this is mostly the price moving between updates, not a cost
* `sum_sq_qty`, `sum_sq_r`, `sum_abs_r`: per-minute sums the windows are built from

**Perpetuals only**

* `funding_rate`, `mark_price`, `mark_dev_bps`: latest predicted funding rate and mark price (OKX sends none), and the mark against the last trade
* `oi_base`, `oi_quote`, `oi_chg_{w}s`: open interest, and its log change
* `liq_{long,short}_{quote,n}`, `liq_{long,short}_quote_{w}s`, `liq_share_{w}s`: value and number of long and short **positions** liquidated; liquidated value as a share of traded value. Binance reports at most one a second

**Quality**

* `qc_book_valid_frac`, `qc_book_outage_s`: share of the minute with a complete, in-sequence book; seconds lost to a recording outage
* `book_age_s`: seconds since the last order-book message before the minute ended. Unlike `qc_book_outage_s`, known at the time, so a model may use it to see a feed going quiet
* `qc_trades_present`, `qc_trades_warm`: trades were recorded; the longest window is full
* `qc_book_depth_{k}bps_coverage`, `qc_slip_{n}k_coverage`: share of the minute in which the recorded book reached far enough
* `qc_book_crossed_frac`, `qc_mid_trade_gap_bps`, `qc_book_reach_bps_min`, `qc_book_snapshot_age_min`: further checks on the rebuilt book
* `qc_funding_age_s`, `qc_oi_age_s`, `qc_liq_known`: age of the futures values used; the liquidation feed was alive, so zero means none

`quality/<YYYY-MM-DD>.csv` (and the same as `.parquet`) sums up each series and day. A series is left out of a day if its book was
never valid, was crossed more than 1% of the time, or sat too far from the trades; the report says so.

## Changes

* **December 2026: every day rebuilt with crypto-lob-stream 0.14.1.** Days from 23 December are built with it every night;
  every day before was rebuilt with it on 25 and 26 December, and each was checked as published. What changes: outages no
  longer blank book columns with hindsight (only once a silence has lasted a minute); new column `book_age_s`; days join
  up exactly at midnight (late trades, order flow after the last second, healing that ends early in the day); no order
  flow is counted against a book that lost a message; Bybit perpetuals' liquidations count as known while funding or
  open interest is arriving. The columns shared with the MAIC study on Binance, Bybit and OKX spot are unchanged.

## How it was checked

For BTC, ETH and SOL spot on Binance, Bybit and OKX, six days were compared with a second, independent recording: depth
within 2 bps had a rank correlation of at least 0.999. The perpetuals, Coinbase and Kraken have not been compared yet.
Every formula is tested against a slow reference version, and every uploaded file is checked against its hash.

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
