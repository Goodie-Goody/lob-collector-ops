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
TOKEN = Path.home() / "collector" / "hf_token"
CONTACT = "drkalugoodness@gmail.com"
HF = f"hf://datasets/{REPO}"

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
  - config_name: trades
    data_files: "v2/trades/**/*.parquet"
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

Free, tick-level **order-book updates, full-book snapshots and trades** from five
cryptocurrency exchanges, recorded from their public websocket feeds and published
**every day**, with a **daily data-quality report** that lists every gap.

| | |
|---|---|
| Exchanges | Binance (spot, USDT-M futures), Bybit (spot, linear), OKX (spot, swap), Coinbase, Kraken |
| Series | 41 (BTC, ETH, SOL, XRP, DOGE on every spot venue, plus LINK, AVAX, DOT, LTC, ADA on some) |
| Detail | every order-book change (level 2) and every trade, millisecond timestamps |
| Period | v2: 20 Aug 2026 onwards, a new day each night; days before 12 Dec are being added from our earlier recorder (v1: Binance only, Jun-Aug 2026) |
| Updates | daily at about 00:45 UTC |
| Format | Parquet (zstd), one file per series per UTC day |
| Recorded with | [crypto-lob-stream](https://pypi.org/project/crypto-lob-stream/) (open source, MIT) |
| Licence | CC BY-NC-SA 4.0: free for non-commercial research and education |
| DOI | [10.57967/hf/9645](https://doi.org/10.57967/hf/9645) |

## Quick start

```python
import polars as pl

trades = pl.read_parquet("{HF}/v2/trades/binance/BTCUSDT/2026-12-14.parquet")
quality = pl.read_parquet("{HF}/v2/coverage/summary.parquet")   # every series, every day
```

To rebuild the order book at any moment, start from a snapshot and apply the updates in
order (`crypto-lob-stream` does this with `reconstruct`).

## Layout

`v2/<table>/<exchange>/<asset>/<YYYY-MM-DD>.parquet`. Asset names follow each exchange
(`BTCUSDT`, `BTC-USDT`, `BTC-USDT-SWAP`, `BTC-USD`, `BTC/USD`).

| Table | One row per | Columns |
|---|---|---|
| `trades` | trade | `timestamp_ms`, `exchange_ts`, `exchange`, `asset`, `trade_id`, `price`, `quantity`, `buyer_maker` |
| `depth` | changed price level | `timestamp_ms`, `exchange_ts`, `exchange`, `asset`, `side`, `price`, `quantity` (0 = level removed), `first_update_id`, `last_update_id` |
| `snapshots` | price level of a full book | `timestamp_ms`, `exchange`, `asset`, `side`, `price`, `quantity`, `last_update_id` |
| `gaps` | detected sequence break | `timestamp_ms`, `expected_update_id`, `received_update_id`, `gap_size` |
| `connections` | connect or disconnect | `timestamp_ms`, `feed`, `event`, `detail` |
| `funding`, `funding_settlements`, `open_interest`, `liquidations` | futures event | see the files; from 12 Dec 2026 `liquidations` adds `order_type`, `time_in_force`, `order_status`, `avg_price`, `last_filled_qty`, `filled_qty_cum` (two viewer subsets, one per column set) |

`timestamp_ms` is when we received the message (UTC, ms); `exchange_ts` is the exchange's
own time. Rows are in arrival order. Binance, Bybit and OKX carry real update ids, so a lost
message shows up as a `gaps` row followed by a fresh snapshot. Coinbase and Kraken ids are
ordering keys only.

## Data quality

Each day has `v2/coverage/<YYYY-MM-DD>.csv`, and `v2/coverage/summary.csv` (also as `summary.parquet`) collects them all.
For every order-book series, measured on the exchange's own clock:

| Column | Meaning |
|---|---|
| `available_pct`, `outages`, `longest_outage_s` | **real gaps**: the stream broke and came back with a fresh snapshot, a sequence gap or a reconnect, or went silent for 5+ min |
| `quiet_s` | seconds when the book did not change, so the exchange sent nothing (**not missing**) |
| `delay_p99_s`, `delay_max_s` | how late messages arrived (late is not lost) |

A typical day: 99.9%+ available, with outages of a few seconds when an exchange drops the
connection (OKX about three times a day). Nothing is patched or filled in.

**Known incidents**
* 12 Dec 2026 ~17:45 to 13 Dec 02:39 UTC: Bybit spot not recorded (a subscription limit, fixed).
* Series added on 12 Dec 2026 start that evening; their earlier days are partial.
* No v2 data for 1 Nov to 6 Dec 2026 (the recorder was off).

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

**Takedown:** if you represent an exchange or other rights holder and want any data removed,
email **{CONTACT}**. It will be taken down promptly, no questions asked.

## Citation

```bibtex
@misc{{kalu2026cryptolobstream,
  author       = {{Kalu, Goodness Chibueze}},
  title        = {{Crypto LOB Stream: daily multi-exchange order-book and trade data}},
  year         = {{2026}},
  publisher    = {{Hugging Face}},
  doi          = {{10.57967/hf/9645}},
  url          = {{https://huggingface.co/datasets/{REPO}}}
}}
```

The DOI was minted at revision `7cf9495` (15 Dec 2026) and opens this page, which keeps
growing every day. To pin exactly what you used, also give the date range, or the commit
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
    HfApi(token=token).upload_file(path_or_fileobj=CARD.encode(), path_in_repo="README.md",
                                   repo_id=REPO, repo_type="dataset",
                                   commit_message="Dataset card for v2: layout, quality reports, licence, takedown, citation")
    print("dataset card updated")


if __name__ == "__main__":
    sys.exit(main())
