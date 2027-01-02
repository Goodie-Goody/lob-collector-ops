# Second recording: pass rules (fixed before any data is downloaded)

First written on 25 and 26 Dec 2026 in the package repository (crypto-lob-stream PR #97, which keeps
the history), and moved here on 26 Dec, where the datasets are made. Neither recording had been
downloaded for these days.

For the perpetuals, Coinbase and Kraken, which the spot check did not cover. These rules are written and committed
before either recording is downloaded for these days; they don't change after the results are seen.
They follow the spot comparison of 8-13 Dec 2026 (maic, `docs/results/FRESH_DAYS_DESIGN.md`, part B),
which used the same depth and trade rules.

## What is compared

| Markets | Second recording | Window (UTC) |
|---|---|---|
| Binance and Bybit perpetuals, BTC, ETH, SOL | CryptoHFTData | 18 Dec 00:00 to 27 Dec 00:00 2026 (9 days) |
| OKX perpetuals, BTC, ETH, SOL | Tardis.dev's free first-of-month data | 1 Jan 2027, then the 1st of each month |
| Kraken, BTC, ETH, SOL | CryptoHFTData | the same 9 days |
| Coinbase, BTC, ETH, SOL | Tardis.dev's free first-of-month data | 1 Jan 2027, then the 1st of each month |

18 Dec is the first full day after Bybit's depth and funding fix and Kraken's move to 100 levels
(both 17 Dec). Tardis.dev makes the first day of each month free for every exchange and data type, so
OKX perpetuals and Coinbase are compared on 1 January 2027 first, then on the 1st of each month after
it. Each new day is added to that series' result, and the cards say how many days it rests on. Our
recorder isn't updated or restarted on those days. (The trial's own window, 1-10 Nov 2026, falls in a
stretch with no data of ours, 31 Oct to 6 Dec, and can't be moved.)

**Before computing anything:** list every known incident in our recording in the window (restarts,
deploys, outages) from `coverage` and `connections`, and add the list here.

**The incidents, listed 29 Dec 2026, before anything was compared** (every one, with its time and
reason, in [SECOND_RECORDING_INCIDENTS.md](SECOND_RECORDING_INCIDENTS.md)):

* **The recorder started seven times**, each group coming back within about two minutes: 18 Dec 11:21,
  20 Dec 17:21 and 22:53, 23 Dec 23:32, 24 Dec 06:34, 25 Dec 06:56 and 15:10 (UTC).
* **Reconnects after a dropped connection**, nearly all "no close frame": Bybit 25, Kraken 15, Binance
  futures 7 (one of them its funding and liquidation feed).
* **Outages** (no book message on the exchange's clock): at most 109 s at a time (Binance futures,
  23 Dec), each series available at least 99.82% of every day. 26 Dec has none.
* **No connection log or snapshot** on days with no reconnect (Binance futures on 22 and 26 Dec,
  every venue on 26 Dec): nothing happened to log. Each book carries on from the day before.

## How

Both recordings go through the same book rebuild and per-minute features (crypto-lob-stream's own),
so only the raw data differs. Checking the feature code itself is a separate check, with separate code.

A minute is **known** in a source if its book is valid for at least 90% of the minute, the same rule
for both. Every comparison uses the minutes known in both; the share known in only one source is
reported both ways, with the incidents above marked.

Units are made the same before comparing: OKX perpetual sizes from contracts to coins with the
contract value of the day, and liquidation sides to "the side of the position closed".

## Rules (per series, over the minutes known in both)

Each rule has two levels, both fixed here: **close**, which a faithful recording of the same public
messages should meet, and **sound**, the level the spot comparison used or its equivalent. A rule
passes at the highest level it meets.

| | Compared | Close | Sound |
|---|---|---|---|
| R1 | 2-bp depth per minute, `book_depth_2bps_min` (as the spot check) | Spearman ≥ 0.99 and median absolute relative difference ≤ 1% | Spearman ≥ 0.95 and ≤ 5% (spot B1) |
| R2 | Trades, matched by the exchange's trade id, same price, size and side | ≥ 99.9% of each source's trades are in the other | ≥ 99% |
| R3 | Trade count and traded size (in coins) per minute, from the raw trades, by exchange time | count Spearman ≥ 0.999; size median absolute relative difference ≤ 0.1% | count ≥ 0.99 (spot B2); size ≤ 1% |
| R4 | Spread at each minute's end, `book_spread_bps_last` | the same on ≥ 95% of minutes, within 1 tick on ≥ 99% | within 1 tick on ≥ 95% |
| R5 | Funding rate (perpetuals) | each published rate within 1e-8 of the other's at the same time, and every settlement in both | the same, allowing one missed settlement per series |
| R6 | Open interest (perpetuals) in coins, `oi_base` | Spearman ≥ 0.995 and median absolute relative difference ≤ 0.1% | Spearman ≥ 0.99 and ≤ 0.5% |
| R7 | Liquidations (perpetuals), same side, price and size | ≥ 98% of each source's in the other, within ±1 s | ≥ 90%, within ±2 s |

**Fixed so the choice can't be made after the results.** Every relative difference is symmetric:
|a − b| divided by the mean of a and b (0 when both are 0), so it is the same whichever recording comes
first. R4 turns each source's spread into a price with its own `mid_last` (spread in bps × mid ÷ 10,000)
and compares the two in the exchange's published tick size for that symbol, recorded with the results:
"the same" is less than half a tick apart, "within 1 tick" is at most one tick apart. R7 doesn't apply
when neither source has a liquidation in the shared minutes, and the cards say so; when only one has
any, none are matched, so R7 fails.

The spot comparison met its depth rule with room to spare (Spearman ≥ 0.999, median difference 0),
which is why "close" asks five times more. Trades are matched one by one where both sources carry the
exchange's trade id; where one doesn't, R2 is skipped and the cards say so. R3 counts by the exchange's
own time, not by when each source received a trade: OKX spot's trade counts per minute agreed with a
Spearman of only 0.93 to 0.99, and a likely cause is trades near a minute boundary that each source
received at slightly different times, which the exchange's time doesn't depend on. R4 is in ticks because spreads sit on one tick most of the time, where a rank correlation says
little. R6 allows more than R3 because open interest is polled, so the two sources sample it at slightly
different times. R7 allows misses because exchanges send liquidations in batches and can drop some under
load, for both sources alike. A rule whose data one source doesn't have is skipped, and the cards say so.

## Details fixed from each source's file formats (27 Dec 2026, before any data was downloaded)

From CryptoHFTData's and Tardis.dev's documentation of their files. Each point decides something the
results could otherwise depend on.

* **Open interest is compared at the exchange's time.** Our recorder polls the current value every few
  seconds; CryptoHFTData stores Binance's 5-minute history with the exchange's time of each point, and
  publishes a point up to an hour later. Every source's points go in at the exchange's time, and R6
  uses the minutes where both have a value no older than 60 s (`qc_oi_age_s`).
* **A deeper book is cut to the levels we record** before it is rebuilt: CryptoHFTData keeps up to
  1,000 levels a side on Kraken, we keep 100. The trimming our export applies to ours is applied to
  theirs, so depth differs only if the data does.
* **Books without update ids are rebuilt the same way on both sides.** Tardis.dev's order-book files
  carry no update ids, so for OKX perpetuals both recordings are rebuilt in arrival order, as Coinbase
  already is; the published features keep using OKX's ids.
* **Trade ids are matched only where both keep the exchange's own id.** Bybit's ids are UUID strings,
  which our recorder turns into numbers with a fixed hash; unless the other source keeps the UUID, R2
  is skipped for Bybit, and the cards say why. Where one source merges the fills of an order at one
  price into one row (our OKX trades do) and the other keeps each fill, R2 matches a merged row to the
  fill with the same trade id, and R3 counts fills.
* **A funding settlement is the rate in force when it is paid, worked out the same way for every
  source.** Not every source has a table of settled rates (Tardis.dev gives only the rate for the next
  payment, and our own `funding_settlements` covers Binance futures only), so for every venue and both
  recordings a settlement is the last rate published before each payment time, from the funding
  updates. R5's settlement check compares those; its rate check compares the published rates as before.
* **Sizes, open interest and liquidations are in coins** for every source: OKX perpetuals' contracts
  are converted with the day's contract value, as ours are, and liquidation sides become the side of
  the position closed, whatever each file means by its side column.
* **Timestamps are read in each source's unit**: milliseconds for ours, nanoseconds for CryptoHFTData's
  receive time, microseconds for Tardis.dev; where a unit is not stated, it is read from the first file
  downloaded and recorded with the results.

## Details fixed when the download code was written (29 Dec 2026, before any data was downloaded)

From CryptoHFTData's dataset pages, read again for the download and conversion code (`compare/`).

* **Binance futures' open interest is polled, not 5-minute history.** CryptoHFTData polls it about every
  5 seconds for the 40 busiest symbols (BTC, ETH and SOL among them) and stores the exchange's time of
  each value in `timestamp`, as our recorder does. R6 is unchanged: both sources' values go in at the
  exchange's time, and the minutes where both have one no older than 60 s are compared.
* **Their files are turned into our raw tables first**, filled the way our recorder fills them for each
  venue (`compare/to_raw.py`), and then both recordings go through the same export and feature build.
  The export's own steps (Binance futures' update ids, Kraken's levels pushed out of the 100 recorded,
  trades sent twice) are then applied to both alike.
* **Kraken's snapshots are cut to the best 100 levels a side** before that, because the export takes the
  depth from the snapshot's size. Their book's updates are kept whole and cut by the export. One
  difference stays: when a level leaves the best 100, Kraken's 100-level feed (ours) names the level
  that moves up into them, and a book cut from 1,000 levels only has it if an update has touched it
  since the snapshot. This can only show deep in the book, away from the 2-bp depth and the spread.
* **Bybit "snapshots" of fewer than 20 levels are dropped from their files and counted**: some of their
  Bybit files carry a top-of-book feed next to the full book (found in the spot study, maic
  `drop_top_of_book_snapshots`). Our recorder doesn't subscribe to it.
* **Symbols are asked for, not assumed**: the download asks CryptoHFTData which symbols each exchange has
  for each kind of file, and stops before downloading anything if one is missing.
* **Liquidation files exist only for hours with a liquidation**, so a missing liquidations hour is not a
  gap. Binance sends at most one liquidation per symbol per second, to them and to us alike.

## Details fixed when the comparison code was written (29 Dec 2026, before anything was computed)

CryptoHFTData's files for the window had been downloaded that evening, and only counted (which hours
exist); none had been opened or compared, and our own days for the window had not been downloaded. The
code is `compare/rules.py` (the rules), `compare/run.py` (the run) and `compare/incidents.py` (the
incident list above).

* **Funding is paid at 00:00, 08:00 and 16:00 UTC** on all six perpetuals compared. R5's settlements are
  the payment times after the window opens, up to and including its end: the one at the opening needs a
  rate from before the window, which neither source's files for the window have.
* **A settlement is missed** by a source whose last rate before the payment time is more than 60 s old,
  the same age R6 allows. A settlement both sources have counts as agreeing when the two rates are
  within 1e-8; a missed one or a different one counts against R5's allowance.
* **R5's rate check compares the rates published at the same exchange time** in both sources, over the
  minutes known in both. Every one must be within 1e-8, at both levels.
* **Tick sizes are read from each exchange's public instrument list** when the comparison runs, and
  recorded with the results. They are today's tick sizes, not necessarily those of 18-26 Dec.
* **The same price or size** means within one part in 10^9 of the larger, for R2 and R7, so a number
  written with different digits isn't a difference. R7 matches one to one: each liquidation, in time
  order, takes the nearest unmatched one in the other source with the same side, price and size.
  (Changed on 30 Dec, before anything was computed: see below.)
* **A rank correlation that can't be computed** (fewer than 3 minutes, or one source constant) fails its
  rule; with fewer than 3 minutes known in both, R1, R3 and R6 are skipped instead, and the cards say so.
* **The package version is the one the server uses**, `PKG_VERSION` in `features/setup.sh`, so the
  feature code compared is the code that made the published features. It is recorded with the results.

## Details changed on review (30 Dec 2026, before anything was computed)

The builds of both sources were still running and no rule had been computed for any series.

* **R7 counts the largest number of one-to-one matches there are**, with the same conditions as before
  (same side, price and size within one part in 10^9, exchange times within the allowance). Taking the
  nearest unmatched one in time order could count fewer matches with one source first than with the
  other: with A at 0 and 2 s and B at 1.8 and 3.8 s, A first matches both, B first only one. The largest
  matching is the same either way, and never fewer than the old count.
* **A recording that changes after it was built is built again.** The build's finished mark holds each
  raw file's name, size and a hash of its whole contents, and the package version;
  if they differ, the work folder is cleared and both builds run again. Converting CryptoHFTData's
  files works the same way per day. A mark from before this was kept is rebuilt, unless the run is
  told with `--adopt-old-markers VERSION` that the files haven't changed since and which package
  version made the build; that version must be the one installed. A work folder may not be,
  hold or sit inside either recording, since it is cleared before a rebuild.
* **A series with no book in a build stops the run** before the build is marked finished, and a series
  missing from a day's coverage report is listed among the incidents.

## Changes after the first results (30 Dec 2026)

The first run (results 30 Dec 09:28 UTC) showed two faults in the comparison code. No rule or threshold
changes; both make the code do what the rules above already say.

* **Our book was read from the window's first minute, with nothing before it.** A book is rebuilt only
  from a snapshot, and our first one on 18 Dec came at 08:39 (Binance futures), 01:34 (Bybit), 01:46
  (Kraken): until then our minutes counted as unknown, 4.04% of the window on Binance futures, though
  our recording has only about five minutes of outage that week (the daily coverage reports). The day
  before the window is now downloaded and built too, wherever a recording has it; the rules still read
  only the window's minutes.
* **R2 ran for Bybit though the exchange's id isn't kept.** CryptoHFTData stores trade ids as INT64 of
  its own, not Bybit's UUIDs, so R2 is skipped for Bybit, as the rule on trade ids says.

## Verdict

Each series gets one of four verdicts, from the rules that apply to it:

* **agrees closely**: every rule passes at "close"
* **agrees**: every rule passes, at "sound" or better
* **partly**: at least one rule passes, but not all
* **disagrees**: no rule passes

Every measured value is published next to its verdict, so a near miss can be seen as near and a wide one
as wide. A rule that fails on timing rather than on missing or wrong data still counts as failed.

The result goes on both dataset cards, whatever it is, with this page, the window and the incidents. Nothing is tuned to make them agree. A disagreement is investigated and
explained on the cards; if it shows a bug, the bug gets its own issue and fix.

Only the comparison numbers are published. Neither CryptoHFTData's nor Tardis.dev's data is shared,
and the downloads and runs happen on Goody's laptop.

## Results (run 31 Dec 2026, 04:01 UTC)

crypto-lob-stream 0.14.1, the rules and code above, unchanged. Every measured value is in
[second_recording/results-2026-12-31.md](second_recording/results-2026-12-31.md).

| Series | Verdict | Rules that failed |
|---|---|---|
| Binance futures BTC, ETH, SOL | partly | R5 (2 of 27 payments missed) |
| Bybit perpetual BTC | partly | R1 (Spearman 0.82 over 1,740 minutes), R5 (rates up to 7.3e-7 apart) |
| Bybit perpetual ETH | partly | R1 (0.92), R5 (2 payments, rates up to 9.6e-7 apart) |
| Bybit perpetual SOL | partly | R1 (0.95, median difference 0.1%: just under "sound"), R5 (1 payment, rates up to 6.2e-7 apart) |
| Kraken BTC, SOL | partly | R1 (Spearman 0.92 with median difference 2.1%; 0.85 with 0) |
| Kraken ETH | partly | R1 (0.91; median difference 0), R4 (the same spread in 92.0% of minutes, within a tick in 93.6%) |

Every other rule passed. Trades (R2, where both keep the exchange's id) matched at 99.77% or more both
ways; trade counts per minute (R3) and open interest (R6) passed "close" everywhere but on Binance ETH
(R3 "sound"); liquidations (R7) passed "close" on Bybit and "sound" on Binance, where only about a third
match within 1 s but 99.65% or more within 2 s.

No series agrees in full, and these verdicts stand as the result of the rules as run. What follows explains
them; it doesn't change them. The Kraken verdicts came from a fault in our comparison code, not in either
recording: see "Kraken: a fault in the comparison" (1 Jan 2027), with the re-run on corrected input.

## Why each rule failed (added after the results, 31 Dec 2026)

Found with `compare/explain.py`, written after the results and run on Goody's laptop. It prints only
times and counts. Each explanation below says what shows it, and whether that proves it or only fits.

* **Binance futures, R5: CryptoHFTData has a gap.** Their order-book files for 20 Dec 15:00 to 23:59
  don't exist (the download recorded them as missing), and the files for 14:00 and 21 Dec 00:00 are
  cut short. Their book is unknown from 20 Dec 14:01 to 21 Dec 00:51 on all three coins (646 to 650 minutes),
  and both missed payments, 20 Dec 16:00 and 21 Dec 00:00, are in it. Of the 737,718 funding rates
  both sources published at the same time, none differ. On the 25 payments whose minute before is
  known in both, none is missed. **Proven**: the missed payments are theirs, and our recording has no
  gap there. This gap is most of the 5.08% of minutes in which our book is known and theirs isn't.
* **Bybit BTC, R1: their book is too shallow for 2 bps.** They record Bybit perpetuals 50 levels a side
  (median of their snapshots), we record 200. Their BTC book spans a median of 1.63 bps from the best
  level to the 50th, so the 2-bp band is out of its reach: it is reached in 1.0% of each minute on
  average in theirs, in all of it in ours, and their depth is empty in 11,216 of the 12,956 minutes
  known in both. R1 was left with the 1,740 minutes where their book happened to reach 2 bps.
  **Proven**: a 50-level book can't measure this band (our own 50-level Bybit perpetual recording, before
  0.12.0, could in under 1% of seconds; [FEATURES.md](https://github.com/Goodie-Goody/crypto-lob-stream/blob/main/docs/FEATURES.md)).
  Their ETH and SOL books reach 2 bps in full, so this doesn't explain R1 on those.
* **Bybit, R5: two readings of a moving estimate.** The funding rate both feeds stream before a payment
  is the exchange's running estimate; the rate paid is fixed at the payment. From Bybit's own funding
  history, each source's rate in force is a median of 2.5e-7 to 4.2e-7 from the rate paid, ours and
  theirs alike on every coin. Where the two differ (2 payments on ETH, 1 on SOL), ours is closer once and
  theirs twice. That is what two readings of a changing estimate would give: R5 compares them at 1e-8,
  finer than either is from the rate paid. **Consistent with** that, not proof of it: the distance from the
  rate paid can't show that either estimate was recorded correctly at its time.
* **Kraken, R4 and R1: a fault in the comparison, not in either recording.** Found on 1 Jan 2027 and
  set out in "Kraken: a fault in the comparison" below: their Kraken book was photographed on their
  receive clock, ours on Kraken's. The explanation first written here (31 Dec), that minutes were cut by
  each recorder's receive time, was wrong: the features place the book by the exchange's time of its
  updates, so neither recorder's clock cuts the minute. Corrected and re-run, Kraken agrees closely.
* **Bybit ETH and SOL R1: not explained yet.** Not by timing at the minute's end: the minutes whose
  2-bp depth differs had a late book update no more often than other minutes. Not by depth: both books
  reach 2 bps in full. Nor by one source seeing more brief dips: that source would be lower in nearly
  every minute that differs, but ours is lower in 43% to 52% of them, and the median minute is the same
  in both (ratio 1.0). One known difference remains untested as its cause: their 50-level book is pushed
  every 20 ms, our 200-level one every 100 ms (Bybit's documentation), so at the moment a second's book
  is taken ours can be up to 100 ms behind theirs. The disagreement is even both ways, as on Binance
  (16% to 28% of minutes differ by over 5%, half each way), where R1 passes "sound". **Open**: it doesn't
  point to a fault in either recording.
* **Bybit BTC, R1, direction.** In the 1,740 minutes where their book reached 2 bps at all, ours is
  lower in 96% of those that differ (median ratio 0.90). That fits the shallow book: their depth is
  counted only in the seconds when 50 levels reach 2 bps, the seconds when the book is packed.

The order-flow imbalance from the best 1, 5 and 10 levels, which both books hold whatever their
depth, has a Spearman of 0.94 to 0.99 on Kraken and 0.90 to 0.98 on Bybit, against 0.87 to 0.98 on
Binance, where nothing else differs.

### Kraken: a fault in the comparison (found 1 Jan 2027)

Written after the results, to explain them; the rules are unchanged.

**The fault.** `compare/to_raw.py`, which turns CryptoHFTData's files into our recorder's layout, took the
first filled of their `event_time`, `transaction_time` and `received_time` as the exchange's time. In their
Kraken files `event_time` equals `received_time` in every row (checked on 19 Dec, 12:00 to 13:00, all three
coins, with `compare/time_columns.py`); Kraken's own time is in `transaction_time`, a median 19 to 27 ms
before it. The features place the book by the exchange's time of its updates, so their Kraken book was
placed by their receive clock and ours by Kraken's: each second's book was taken at a different moment in
each. Their Binance and Bybit files hold the exchange's time in `event_time`, and were converted right.

**How it was found.** Matching the raw book rows of the two recordings (`compare/raw_diff.py`, 19 Dec)
found almost none alike on (exchange time, side, price, size): 0.36% of ours on Kraken ETH, 2.7% even on
Binance BTC, whose books agree. `compare/key_check.py` then matched on each part but one: without the
exchange time, 77% of our Kraken ETH rows and 98.5% of our Binance BTC rows match, and their Kraken
exchange time equals their receive time in all rows. On Binance, rows of the same message (the same
update id) carry the same exchange time in 99.93% of cases: the two recordings' messages are split at
different moments (2.8% of rows share an update id), which explains the low match there, not a time fault.

**The fix and the re-run.** `to_raw.py` now passes over a time column that only copies `received_time`
(tested). Their Kraken files were converted again into a new folder, and the comparison run on the three
Kraken series with the same rules, the same package (0.14.1) and our recording unchanged; the 31 Dec inputs
and results are kept as they were. What would disprove the fault as the cause was written down before the
run: R1 and R4 not moving towards passing.

| Series | Verdict (31 Dec, fault) | Verdict (1 Jan, corrected) | R1 Spearman | R4 same spread |
|---|---|---|---|---|
| Kraken BTC | partly | agrees closely | 0.99976 | 99.93% of minutes |
| Kraken ETH | partly | agrees closely | 0.99971 | 99.90% |
| Kraken SOL | partly | agrees closely | 0.99906 | 99.98% |

Every measured value is in [second_recording/results-kraken-2027-01-01.md](second_recording/results-kraken-2027-01-01.md).
Trades (R2) match at 99.98% or more both ways. **Proven**: the Kraken disagreement was the comparison's
fault, and the two Kraken recordings agree closely.

Some differences are known to remain, too small to move the rules: CryptoHFTData records Kraken 1,000
levels a side, we record 100, so a level that moves back into our best 100 is sent to us again and not to
them (77%, not all, of our rows match theirs without the time).

### Streams, update chains and Bybit trades (checked 2 Jan 2027)

Written after the results, to explain them; the rules are unchanged. With `compare/checks.py`, on 19 Dec
12:00 to 13:00 for the books, over the whole window for trades.

* **The two recordings hold different book streams.** Ours steps every 100 ms on both venues, as
  subscribed: 9.8 messages a second on Binance BTC, 10.0 on Bybit ETH. Theirs steps every 20 ms on Bybit
  ETH (40.4 a second), as Bybit documents for the 50-level book, and every 26 ms (median) on Binance BTC
  (37.6 a second). Binance documents 100 ms as the fastest public diff-depth stream; the only stream
  CryptoHFTData's own documentation names is `btcusdt@depth@0ms`, in its Binance futures example
  (https://www.cryptohftdata.com/datasets/crypto-orderbook-data), which fits what was measured, though
  the page doesn't say it is what they record. That theirs is a faster stream is measured, and it
  explains why their Binance files hold more rows than ours (4.9 million against 3.5 million in the hour). **Proven**: at the moment each
  second's book is taken, ours can be up to 100 ms behind theirs on both venues. How much of R1's
  disagreement on Bybit ETH and SOL that accounts for is still untested.
* **Binance update chains are unbroken in both.** In each recording every message's previous update id
  equals the update id of the message before it: 35,292 of 35,292 links in ours, 135,213 of 135,213 in
  theirs. **Proven** for that hour: no gap in either, and their update ids survive the conversion.
* **Bybit trades match one for one without ids.** CryptoHFTData keeps no Bybit trade id, so R2 was
  skipped. Matched on (trade time, price, size, side) instead, 99.97% of ours are in theirs and 99.97% of
  theirs in ours on BTC and on ETH. On Binance, matched the same way over the whole window, 99.87% of
  theirs are in ours and 95.4% of ours in theirs: we hold 2.2 million trades they don't, from their
  11-hour gap on 20 Dec. **Proven**: the two recordings' Bybit trades agree.

### What this does and doesn't show

The rules measure agreement, and treat both recordings alike: a failed rule says the two differ, not
which is wrong. None of the failures above points to missing or wrong data in our recording. But two
recordings of the same exchange feeds can agree on a fault in the feed itself, so agreement is not
proof of correctness. The exchange's own checks are: Binance's update ids and Bybit's and OKX's
sequence numbers are checked as we record, and Kraken's per-message checksum of its best 10 levels
can be (it is off on the recorders; turning it on is a follow-up). Coinbase has neither, so its
comparison with Tardis.dev's first-of-month data matters most.

One problem in crypto-lob-stream itself came out of this, not touching these results: replay cuts a
Kraken book to its depth after each message, where Kraken's documentation says after each level, so
the deepest level can be dropped. It has its own issue.

### For the dataset cards

> **Second recording (18 to 27 Dec 2026).** Our Binance and Bybit perpetual and Kraken recordings were
> compared with CryptoHFTData's, by rules fixed before either was downloaded
> ([pass rules and results](https://github.com/Goodie-Goody/lob-collector-ops/blob/main/docs/SECOND_RECORDING.md)).
> Kraken agrees closely on every rule (BTC, ETH and SOL). Binance and Bybit agree partly. The first run
> reported Kraken as agreeing partly too; that came from a fault in our comparison code, which placed
> CryptoHFTData's Kraken book by their receive time instead of Kraken's, found and fixed on 1 January 2027
> and the run repeated under the same rules. On Binance and Kraken, trades match one for one by the
> exchange's trade id at 99.7% or more; on Bybit, where CryptoHFTData keeps no trade id, 99.97% match on
> time, price, size and side (checked after the results, on 2 January 2027). Trade
> counts, open interest and liquidations agree within the rules. Two of the rules that failed are
> explained: an 11-hour outage in CryptoHFTData's Binance data (both missed funding payments fall in it),
> and their 50-level Bybit book being too shallow for 2-bp depth on BTC. Bybit's funding rates differ by
> less than either is from the rate paid, which is consistent with two readings of the exchange's moving
> estimate but doesn't show which, if either, was right when it was recorded. The minute's lowest 2-bp
> depth differs more than the rules allow on Bybit ETH and SOL, evenly in both directions; its cause
> isn't known yet (their Bybit book is pushed every 20 ms, ours every 100 ms, one untested candidate).
> None of this points to missing or wrong data in ours. Coinbase and OKX perpetuals are compared with Tardis.dev's data from 1 January 2027.
