# Second recording: results (2026-12-18 00:00 to 2026-12-27 00:00 UTC)

Kraken only, re-run 1 Jan 2027 with CryptoHFTData's Kraken files converted again after the fault in
`compare/to_raw.py` was fixed (their `event_time` is their receive time; Kraken's own time is in
`transaction_time`). The rules and the package are those of the 31 Dec run. See "Kraken: a fault in the
comparison" in [../SECOND_RECORDING.md](../SECOND_RECORDING.md).

crypto-lob-stream 0.14.1, run 2027-01-01 18:27 UTC. Rules: docs/SECOND_RECORDING.md.

| Series | Verdict | Minutes known in both | Ours only | Theirs only |
|---|---|---|---|---|
| kraken.BTCUSD | agrees closely | 12,871 | 0.66% | 0.03% |
| kraken.ETHUSD | agrees closely | 12,942 | 0.11% | 0.03% |
| kraken.SOLUSD | agrees closely | 12,906 | 0.39% | 0.03% |

## kraken.BTCUSD: agrees closely

| Rule | Level | Values | Note |
|---|---|---|---|
| R1 | close | minutes 12871, spearman 0.999758, median_rel_diff 0 |  |
| R2 | close | trades_a 1374443, trades_b 1374680, matched 1374443, share_a_in_b 1, share_b_in_a 0.999828 |  |
| R3 | close | minutes 12871, count_spearman 0.999821, size_median_rel_diff 0 |  |
| R4 | close | minutes 12871, tick 0.1, same_share 0.999301, within_1_tick_share 0.999301 |  |
| R5 | skipped |  | not a perpetual |
| R6 | skipped |  | not a perpetual |
| R7 | skipped |  | not a perpetual |

## kraken.ETHUSD: agrees closely

| Rule | Level | Values | Note |
|---|---|---|---|
| R1 | close | minutes 12942, spearman 0.999706, median_rel_diff 0 |  |
| R2 | close | trades_a 407292, trades_b 407340, matched 407292, share_a_in_b 1, share_b_in_a 0.999882 |  |
| R3 | close | minutes 12942, count_spearman 0.999847, size_median_rel_diff 0 |  |
| R4 | close | minutes 12942, tick 0.01, same_share 0.998996, within_1_tick_share 0.999305 |  |
| R5 | skipped |  | not a perpetual |
| R6 | skipped |  | not a perpetual |
| R7 | skipped |  | not a perpetual |

## kraken.SOLUSD: agrees closely

| Rule | Level | Values | Note |
|---|---|---|---|
| R1 | close | minutes 12906, spearman 0.999061, median_rel_diff 0 |  |
| R2 | close | trades_a 288488, trades_b 288560, matched 288488, share_a_in_b 1, share_b_in_a 0.99975 |  |
| R3 | close | minutes 12906, count_spearman 0.999329, size_median_rel_diff 0 |  |
| R4 | close | minutes 12906, tick 0.01, same_share 0.999845, within_1_tick_share 1 |  |
| R5 | skipped |  | not a perpetual |
| R6 | skipped |  | not a perpetual |
| R7 | skipped |  | not a perpetual |
