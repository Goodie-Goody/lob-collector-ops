# Data dictionary: crypto-lob-stream (v2)

Every table and column published under `v2/` in the Hugging Face dataset
[`Goooddy/crypto-lob-stream`](https://huggingface.co/datasets/Goooddy/crypto-lob-stream).
Files are laid out as `v2/<table>/<exchange>/<asset>/<YYYY-MM-DD>.parquet`, one file per
series per UTC day, zstd-compressed.

Types are Apache Arrow / Parquet types as written by
[crypto-lob-stream](https://pypi.org/project/crypto-lob-stream/) (`crypto_lob_stream/schemas.py`).
"Empty" means null. Exchange fields are passed through as the exchange sends them, except
where a row below says otherwise; nothing is filled in, patched or re-timed.

## Conventions used in every table

| Column | Type | Meaning |
|---|---|---|
| `timestamp_ms` | int64 | When the recorder **received** the message, in milliseconds since 1970-01-01 UTC (for REST-polled tables, when the response was read). Never taken from the exchange. Present in every table, so it is always safe to sort and join on. |
| `exchange_ts` | int64 | The exchange's **own** time for the event, ms since 1970-01-01 UTC. Empty when the exchange sent none for that message; never filled with `timestamp_ms`. `timestamp_ms - exchange_ts` is the delivery delay. |
| `exchange` | string | `binance`, `binance_futures`, `bybit`, `bybit_linear`, `okx`, `okx_swap`, `coinbase`, `kraken`. |
| `asset` | string | The instrument as the exchange names it, upper case: `BTCUSDT` (Binance, Bybit), `BTC-USDT` (OKX spot), `BTC-USDT-SWAP` (OKX perpetual), `BTC-USD` (Coinbase), `BTC/USD` (Kraken). |
| `price` | float64 | In the quote currency of the instrument (USDT or USD). |
| `quantity` | float64 | As the exchange sends it: **base asset** (e.g. BTC) on every spot market and on Binance and Bybit futures; **contracts** on OKX perpetuals (`*-SWAP`; multiply by OKX's contract size for the instrument to get the base asset). |
| `side` (books) | string | `bid` or `ask`. |

Rows are in arrival order within a file. A file holds rows whose `timestamp_ms` falls inside
its UTC day.

---

## `trades`

One row per trade (on OKX, per group of fills; see `fill_count`).

| Column | Type | Meaning | Empty when |
|---|---|---|---|
| `timestamp_ms` | int64 | receive time | never |
| `exchange_ts` | int64 | trade time on the exchange | the exchange sent none (rare) |
| `exchange`, `asset` | string | see conventions | never |
| `trade_id` | int64 | The exchange's trade id. Bybit sends some ids as text (UUIDs, on `bybit_linear`); these are turned into a number with a fixed 64-bit hash from 12 Dec 2026 (crypto-lob-stream 0.10.0). **Before 12 Dec 2026 that hash changed whenever the recorder restarted**, so Bybit linear ids from then are unique within a run but not comparable across days. Ids that are already numbers (every other exchange, and Bybit ids sent as numbers) are the exchange's own. | 0 if Coinbase or Kraken omitted it |
| `price`, `quantity` | float64 | trade price and size | never |
| `buyer_maker` | bool | `true` when the **buyer was the resting (maker) order**, i.e. the aggressor sold. Normalised from each exchange's own convention (Binance `m`; Bybit, OKX and Kraken send the taker side; Coinbase sends the maker side). | never |
| `fill_count` | int32 | OKX only: how many fills of one taker order at one price this row stands for (OKX merges them; its `count` field). | every non-OKX row; every row before 15 Dec 2026 (the column does not exist in older files) |

Because older files lack `fill_count`, the Hugging Face viewer shows two subsets:
`trades` (from 15 Dec 2026) and `trades_before_2026_12_15`. To read both as one table in polars,
use `pl.scan_parquet(..., missing_columns="insert")` or `pl.concat(frames, how="diagonal")`.

**Duplicates.** After a reconnect an exchange can resend recent trades. Deduplicate on
`(exchange, asset, trade_id)` if your analysis counts trades.

## `depth`

One row per price level that changed in an incremental order-book update. Rebuild a book by
starting from a `snapshots` row set and applying these in order (the dataset card has code).

| Column | Type | Meaning | Empty when |
|---|---|---|---|
| `timestamp_ms` | int64 | receive time | never |
| `exchange_ts` | int64 | update time on the exchange | the exchange sent none |
| `exchange`, `asset` | string | see conventions | never |
| `side` | string | `bid` or `ask` | never |
| `price` | float64 | the level | never |
| `quantity` | float64 | the **new total** size at that level (not a change). **0 = the level was removed.** | never |
| `first_update_id` | int64 | see below | never |
| `last_update_id` | int64 | see below | never |

All levels from one exchange message share the same `timestamp_ms` and update ids.

What the update ids are, by exchange:

| Exchange | `first_update_id` | `last_update_id` | Real sequence? |
|---|---|---|---|
| `binance` | `U`, first update in the event | `u`, last update in the event | yes |
| `binance_futures` | `pu`, last update id of the previous event | `u` | yes |
| `bybit`, `bybit_linear` | `u` | `u` (same) | yes |
| `okx`, `okx_swap` | `prevSeqId` | `seqId` | yes |
| `coinbase` | message time (ms) | message time (ms) | **no**: an ordering key only |
| `kraken` | message time (ms) | message time (ms) | **no**: an ordering key only |

Book depth captured: Binance and Binance futures every changed level (100 ms batches);
Coinbase the full book; OKX 400 levels per side; Bybit spot 50 levels per side. Two were
deepened with crypto-lob-stream 0.12.0 on 17 Dec 2026 (the restart is in `connections`):

| | Before | From the restart on 17 Dec 2026 |
|---|---|---|
| `bybit_linear` | 50 levels, sent every 20 ms | 200 levels, sent every 100 ms |
| `kraken` | 25 levels | 100 levels |

**Kraken does not announce levels that fall out of the recorded depth.** After each message, cut
your book to that depth (25 before the change, 100 after) on each side, or dropped levels stay in
it as orders that no longer exist. Each snapshot has exactly that many levels per side, so it tells
you which applies. crypto-lob-stream 0.12.0 does this for you in `reconstruct()` and in its features.

## `snapshots`

One row per price level of a full order book, taken when the recorder connects and after
every detected sequence gap.

| Column | Type | Meaning |
|---|---|---|
| `timestamp_ms` | int64 | receive time. All rows of one snapshot share it. |
| `exchange`, `asset` | string | see conventions |
| `side` | string | `bid` or `ask` |
| `price`, `quantity` | float64 | the level and its total size |
| `last_update_id` | int64 | the book's update id at the snapshot (same scale as `depth.last_update_id`; on Coinbase and Kraken a time) |

There is no `exchange_ts`: most snapshot sources carry none (Binance's REST snapshot has none at all).
Source: Binance and Binance futures, REST, 1,000 levels per side; all others, the exchange's
websocket snapshot at the depths above.

**A book needs the latest snapshot before your time, which may be in an earlier day's file**
(a snapshot is only taken on connect or after a gap). Since December 2026 each day also has
hourly `checkpoints`.

## `checkpoints`

The same columns as `snapshots`: every full book once an hour, asked for 10 seconds past the hour. First files in
December 2026. On Binance, Binance Futures and Coinbase, the first one of a day lets you
use that day without the day before, from about 20 seconds past midnight. For the seconds before that, start from the
latest earlier snapshot. If a checkpoint is missing (the exchange was down), do the same, or wait for the next one.

**On Kraken, Bybit and OKX, start from a snapshot, and use checkpoints to check your book.** They record a fixed
number of levels, and one that drops out is not always announced. Started from a checkpoint, an order that no longer
exists can stay in the book, and even become its best price later.

They come from a separate request, not from the recorded connection. To rebuild a book from one:

1. Take the rows of one `timestamp_ms`.
2. **Binance and Binance Futures:** apply the `depth` rows with a `last_update_id` above the checkpoint's, as with a
   snapshot. That is all.
3. **Coinbase:** apply the `depth` rows received (`timestamp_ms`) from the start of that hour onwards, in order.
   Use the book from 10 seconds after the checkpoint's `timestamp_ms`.

`quantity` is a total, not a change, so applying an update the checkpoint already contains does no harm.

**Limits:**
- **Stop at a row in `gaps` or a reconnect in `connections`**, as always: the book is unknown until the next snapshot
  or checkpoint. On Binance a higher `last_update_id` does not mean nothing was missed.
- On Coinbase, a connection running more than 10 seconds behind can leave some levels wrong.

They are also an independent book to compare a rebuilt one with.

## `gaps`

One row per detected break in the update-id sequence (Binance, Bybit and OKX only; Coinbase
and Kraken have no sequence ids, so no rows). A fresh snapshot follows each gap.

| Column | Type | Meaning |
|---|---|---|
| `timestamp_ms` | int64 | receive time of the message that showed the break |
| `exchange`, `asset` | string | see conventions |
| `expected_update_id` | int64 | the id the next update should have continued from |
| `received_update_id` | int64 | the id it actually had |
| `gap_size` | int64 | `received - expected`. **Negative** means an out-of-order or repeated update, not lost data. |

## `connections` (from 12 Dec 2026)

One row per websocket connect or disconnect.

| Column | Type | Meaning |
|---|---|---|
| `timestamp_ms` | int64 | when it happened (receive clock) |
| `exchange` | string | see conventions |
| `asset` | string | always `ALL`: one connection carries every asset of that exchange |
| `feed` | string | `main` (books and trades) or `aux` (a second connection; Binance futures uses it for mark price, funding and liquidations) |
| `event` | string | `connect` or `disconnect` |
| `detail` | string | the URL on connect; the reason (close code or error) on disconnect |

## `maintenance` (from December 2026)

Maintenance announced by Kraken and OKX, read every 15 minutes. One row when a notice appears and one each time it
changes, so use the last row of each `notice_id`. After a restart, notices still listed are saved again. This is what
the exchange planned, not what happened: for that, use `connections` and the coverage report.

| Column | Type | Meaning |
|---|---|---|
| `timestamp_ms` | int64 | when the notice was read |
| `exchange`, `asset` | string | `kraken`, `okx` or `okx_swap` (OKX has one feed for both); `asset` is always `ALL` |
| `notice_id` | string | the exchange's id; for OKX, made of the start time, service and title |
| `state` | string | `scheduled`, `ongoing`, `pre_open`, or `removed`: no longer listed. Before `start_ms` that means called off or moved, after it started or finished |
| `start_ms`, `end_ms` | int64 | announced start and expected end (can be empty) |
| `affects` | string | services affected: not every notice stops market data |
| `title`, `url` | string | as sent |

Other exchanges are not in this table. Maintenance we know of from them is listed by hand in
[`maintenance.json`](https://github.com/Goodie-Goody/lob-collector-ops/blob/main/collector/maintenance.json).

---

## Futures tables

`binance_futures`, `bybit_linear` and `okx_swap` only.

### `funding`

The **predicted** funding rate for the next settlement, as the exchange streams it.

| Column | Type | Meaning | Empty when |
|---|---|---|---|
| `timestamp_ms`, `exchange_ts` | int64 | receive time; exchange event time | `exchange_ts` if not sent |
| `exchange`, `asset` | string | see conventions | never |
| `mark_price` | float64 | mark price | always on `okx_swap` (OKX's funding channel has no mark price) |
| `funding_rate` | float64 | predicted rate for the next settlement, as a fraction (0.0001 = 0.01%) | never |
| `next_funding_ms` | int64 | time of the coming settlement, the one `funding_rate` is for, ms since 1970-01-01 UTC. On `okx_swap` the recorder used to save the settlement after it; the published files were corrected in December 2026 | `okx_swap` from 18 Dec 2026, if OKX sends no time |

How often: Binance about every second (`markPrice@1s`); Bybit up to once a second from 17 Dec
2026; OKX when OKX pushes an update (about once a minute).

**Bybit before 17 Dec 2026 is nearly empty**, about six rows a day, one at each connection. Bybit
sends only the fields that changed, and the recorder kept a row only when all three came together
(fixed in crypto-lob-stream 0.12.0). Open interest, trades, books and liquidations were not affected.

### `funding_settlements` (from 12 Dec 2026, Binance futures only)

One row per **settled** funding event, read from Binance's REST funding history (every hour).

| Column | Type | Meaning |
|---|---|---|
| `timestamp_ms` | int64 | when the history was read |
| `exchange_ts` | int64 | the settlement time |
| `exchange`, `asset` | string | see conventions |
| `funding_rate` | float64 | the settled rate, as a fraction |
| `mark_price` | float64 | mark price at settlement |

Each read returns the last few settlements; only new ones are written, but **after a recorder
restart the first read can repeat recent ones**. Deduplicate on `(exchange, asset, exchange_ts)`.

### `open_interest`

| Column | Type | Meaning | Empty when |
|---|---|---|---|
| `timestamp_ms`, `exchange_ts` | int64 | receive (or poll) time; the exchange's time for the figure | `exchange_ts` if not sent |
| `exchange`, `asset` | string | see conventions | never |
| `open_interest` | float64 | open positions: base asset on Binance and Bybit, **contracts** on OKX | never |
| `open_interest_value` | float64 | the same in the quote currency (USD/USDT) | always on `binance_futures` (Binance does not provide it) |

How often: Binance is polled over REST every 30 s (it has no stream for this); Bybit with its
ticker messages; OKX when it pushes an update.

### `liquidations`

One row per forced liquidation the exchange publishes.

| Column | Type | Meaning | Empty when |
|---|---|---|---|
| `timestamp_ms`, `exchange_ts` | int64 | receive time; liquidation time on the exchange | never |
| `exchange`, `asset` | string | see conventions | never |
| `side` | string | **Means different things by exchange; see below.** Lower case (`buy`/`sell`). | never |
| `price` | float64 | Binance: the liquidation order's price. Bybit and OKX: the bankruptcy price. | never |
| `quantity` | float64 | Binance: the order's original quantity (base). Bybit: executed size (base). OKX: size in **contracts**. | never |
| `order_type` | string | e.g. `LIMIT` | not `binance_futures`, and before 12 Dec 2026 |
| `time_in_force` | string | e.g. `IOC` | as above |
| `order_status` | string | e.g. `FILLED`, `PARTIALLY_FILLED` | as above |
| `avg_price` | float64 | average fill price | as above |
| `last_filled_qty` | float64 | quantity filled in this update | as above |
| `filled_qty_cum` | float64 | quantity filled so far | as above |

**`side` is not the same on every exchange.** Each exchange's own convention is kept:

| Exchange | `side` is | A long position was liquidated when `side` is |
|---|---|---|
| `binance_futures` | the side of the liquidation **order** | `sell` |
| `okx_swap` | the side of the liquidation **order** | `sell` |
| `bybit_linear` | the side of the liquidated **position** | `buy` |

To get "which positions were liquidated" across exchanges, flip Bybit:
`long_liquidated = (side == "sell") if exchange != "bybit_linear" else (side == "buy")`.

Binance's stream sends at most one liquidation per instrument per second (its own limit), so
it undercounts in busy moments; Bybit's `allLiquidation` feed sends every one. The six order
columns were added on 12 Dec 2026, so the viewer shows `liquidations` and
`liquidations_before_2026_12_12`.

---

## Quality and checking files

### `coverage/<YYYY-MM-DD>.csv` and `coverage/summary.parquet`

One row per series per day (`summary` adds a `day` column and keeps `depth` series only).

| Column | Meaning |
|---|---|
| `series` | `<table>/<exchange>/<asset>` |
| `table` | the table name |
| `rows` | rows in that day's file |
| `first_utc`, `last_utc` | time of the first and last row (HH:MM:SS UTC) |
| `available_pct` | share of the day the book stream was **not** broken (order books only) |
| `outages`, `outage_s`, `longest_outage_s` | real gaps: the stream broke and came back with a fresh snapshot, a sequence gap or a reconnect, or went silent for 5+ minutes. From 17 Dec 2026 this includes breaks of 1 to 2 seconds that end in a fresh snapshot (the recorder now reconnects at once; before, every break lasted 5 seconds or more). Breaks of under a second are only in the `connections` table |
| `quiet_stretches`, `quiet_s`, `longest_quiet_s` | seconds when the book did not change, so the exchange sent nothing (**not missing data**) |
| `update_seconds_pct` | share of the day's seconds with at least one book update |
| `clock` | `exchange` if measured on `exchange_ts`, `receive` if on `timestamp_ms` |
| `delay_p99_s`, `delay_max_s` | `timestamp_ms - exchange_ts` in seconds: 99th percentile (from an even sample of up to 2,000 messages per file) and exact maximum. Late is not lost. |
| `delay_min_s` | the exact minimum. Below 0 means a message was received before the exchange says it sent it, so one of the two clocks is off. In files since December 2026. |

The order-book columns are empty for other tables.

### `manifests/<YYYY-MM-DD>.csv` and `.sha256`

| Column | Meaning |
|---|---|
| `path` | path of the file in the dataset |
| `bytes` | file size |
| `rows` | rows in the file |
| `sha256` | SHA-256 of the file |

The `.sha256` file holds the same hashes in the format `sha256sum -c` reads, with paths from
the dataset's root. From 16 Dec 2026, each day's files are checked against the hashes Hugging Face
stores before the day counts as uploaded.

---

## Rebuilding a book

Start from the last snapshot before your time, which may be in the previous day's file, then apply the `depth` rows
after it. If a `gaps` row falls in between, the book is unknown from the gap until
the next snapshot.

* **Binance, Bybit, OKX:** keep rows whose `last_update_id` is higher than the snapshot's.
* **Coinbase and Kraken:** keep rows whose `timestamp_ms` is at or after the snapshot's. They send no sequence ids.
* **Kraken:** use `max_depth=25` before 17 Dec 2026 and 100 after it (see `depth`).

## Checking a download

Every day has `v2/manifests/<YYYY-MM-DD>.csv`, listing each file of
that day with its size, row count and SHA-256, and the same hashes in `<YYYY-MM-DD>.sha256`.
The hashes are checked against the ones Hugging Face stores before a day counts as uploaded.
With the command-line tool, from the folder you downloaded into:

```bash
huggingface-cli download Goooddy/crypto-lob-stream --repo-type dataset --local-dir crypto-lob-stream \
    --include "v2/*/*/*/2026-12-15.parquet" "v2/manifests/2026-12-15.sha256"
cd crypto-lob-stream && sha256sum -c v2/manifests/2026-12-15.sha256
```

Or in Python:

```python
import hashlib, polars as pl
from huggingface_hub import HfApi, hf_hub_download
repo = "Goooddy/crypto-lob-stream"
rev = HfApi().dataset_info(repo).sha          # one fixed version for the list and the files
get = lambda path: hf_hub_download(repo, path, repo_type="dataset", revision=rev)
man = pl.read_csv(get("v2/manifests/2026-12-15.csv"))
for path, sha in man.select("path", "sha256").iter_rows():
    with open(get(path), "rb") as fh:
        assert hashlib.file_digest(fh, "sha256").hexdigest() == sha, path
```

The checksums show that a copy is intact. To be sure you have exactly the files someone else
used, download (and cite) a fixed revision: its commit hash pins every file in it.

## Which recorder made which files

Columns were added as the recorder improved, so what a file contains depends on when it
was recorded:

| Period | Recorded with | Files |
|---|---|---|
| Jun to Aug 2026 (v1, top-level folders) | the earlier v1 recorder | Binance spot only; no exchange timestamps |
| 20 Aug to 30 Oct 2026 | crypto-lob-stream on Google Cloud: 0.9.0 from 21 Aug, 0.9.2 from 30 Aug | exchange timestamps (`exchange_ts`); basic liquidation fields; no connection log. A file-overwrite bug, fixed in 0.9.2 (released 30 Aug), affects 20 to 29 Aug |
| 31 Oct to 6 Dec 2026 | recorder off | no data |
| 7 to 11 Dec 2026 | crypto-lob-stream on Google Cloud: 0.9.2, then 0.9.3 from 7 Dec 14:16 UTC | as above |
| 12 to 15 Dec 2026 | crypto-lob-stream 0.10.0 on Oracle Cloud | adds the `connections` table, full liquidation fields and funding settlements |
| 15 Dec 2026 to 17 Dec 2026 | crypto-lob-stream 0.11.0 with uvloop on Oracle Cloud | adds `trades.fill_count` (exact OKX trade counts) |
| 17 to 18 Dec 2026 | crypto-lob-stream 0.12.0 on Oracle Cloud, 0.12.2 from later the same morning | Bybit linear funding up to once a second (was about six rows a day); deeper books: Bybit linear 200 levels (was 50), Kraken 100 (was 25); 0.12.2 reconnects at once after a drop instead of after 5 s |
| 18 to 20 Dec 2026 | crypto-lob-stream 0.12.4 on Oracle Cloud | OKX `next_funding_ms` is saved correctly (earlier files were corrected afterwards) |
| 20 Dec 2026 | crypto-lob-stream 0.13.0 on Oracle Cloud, from the evening | adds the hourly `checkpoints` |
| from the update to 0.14.0 | crypto-lob-stream 0.14.0 on Oracle Cloud | adds the `maintenance` table |

Shorter interruptions: 30 August starts at 15:10 UTC and 17 September late in the day. Series added on 12 December
2026 start that evening. Bybit spot is missing from 17:45 UTC on 12 December to 02:39 on 13 December.

## v1 (top-level `depth/`, `snapshots/` and `trades/`; Binance, June to August 2026)

The original files at the top level (`depth/`, `snapshots/`, `trades/`, monthly) are kept as
they were. A file-naming bug overwrote part of them: about 93% of June, 88% of July and 52% of
August survives. On 5 July 2026 recording paused for 43 minutes; treat it as a hard reset.
Use v2 for new work.

Licence and missing days: see the [dataset card](https://huggingface.co/datasets/Goooddy/crypto-lob-stream).
