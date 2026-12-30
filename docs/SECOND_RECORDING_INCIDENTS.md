# Incidents in our recording, 18-26 Dec 2026

Every known incident in our recording over the CryptoHFTData window, for the comparison in [SECOND_RECORDING.md](SECOND_RECORDING.md). Printed by `compare/incidents.py` from the published dataset's connection logs and coverage reports on 29 Dec 2026, before anything was compared. "start" is a connect with no disconnect before it: the recorder started (a restart, a deploy or a reboot).

## Connections, 2026-12-18 to 2026-12-26

| time | venue | feed | event | detail |
|---|---|---|---|---|
| 2026-12-18 01:34:12 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 01:34:12 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-18 01:46:34 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 01:46:34 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-18 03:17:59 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 03:18:00 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-18 03:54:05 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 03:54:06 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-18 07:07:09 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 07:07:10 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-18 07:23:29 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 07:23:30 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-18 08:39:30 | binance_futures | main | disconnect | closed |
| 2026-12-18 08:39:31 | binance_futures | main | connect | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-18 11:21:17 | binance_futures | aux | start (no disconnect before it) | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-18 11:21:17 | binance_futures | main | start (no disconnect before it) | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-18 11:22:18 | bybit_linear | main | start (no disconnect before it) | wss://stream.bybit.com/v5/public/linear |
| 2026-12-18 11:23:40 | kraken | main | start (no disconnect before it) | wss://ws.kraken.com/v2 |
| 2026-12-18 22:35:44 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 22:35:44 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-18 23:55:16 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-18 23:55:16 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-19 00:34:59 | binance_futures | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 00:35:00 | binance_futures | main | connect | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-19 01:29:47 | binance_futures | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 01:29:47 | binance_futures | main | connect | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-19 01:45:38 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 01:45:39 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-19 03:17:52 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 03:17:53 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-19 04:27:50 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 04:27:50 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-19 06:20:25 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 06:20:26 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-19 06:37:24 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 06:37:25 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-19 06:54:40 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 06:54:41 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-19 10:31:56 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 10:31:56 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-19 16:30:20 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-19 16:30:20 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-20 01:18:03 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-20 01:18:04 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-20 01:46:47 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-20 01:46:47 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-20 04:34:39 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-20 04:34:40 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-20 07:48:41 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-20 07:48:42 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-20 08:44:40 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-20 08:44:40 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-20 14:00:24 | binance_futures | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-20 14:00:25 | binance_futures | main | connect | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-20 17:21:46 | binance_futures | aux | start (no disconnect before it) | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-20 17:21:46 | binance_futures | main | start (no disconnect before it) | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-20 17:22:47 | bybit_linear | main | start (no disconnect before it) | wss://stream.bybit.com/v5/public/linear |
| 2026-12-20 17:24:08 | kraken | main | start (no disconnect before it) | wss://ws.kraken.com/v2 |
| 2026-12-20 22:53:32 | binance_futures | main | start (no disconnect before it) | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-20 22:53:32 | binance_futures | aux | start (no disconnect before it) | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-20 22:54:33 | bybit_linear | main | start (no disconnect before it) | wss://stream.bybit.com/v5/public/linear |
| 2026-12-20 22:55:54 | kraken | main | start (no disconnect before it) | wss://ws.kraken.com/v2 |
| 2026-12-21 02:12:25 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-21 02:12:26 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-21 03:25:01 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-21 03:25:02 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-21 04:13:52 | binance_futures | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-21 04:13:52 | binance_futures | main | connect | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-21 04:59:08 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-21 04:59:09 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-21 05:35:36 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-21 05:35:37 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-21 17:58:11 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-21 17:58:11 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-22 02:53:26 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-22 02:53:26 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-22 05:00:06 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-22 05:00:06 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-22 05:17:47 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-22 05:17:47 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-22 06:49:31 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-22 06:49:32 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-22 07:27:13 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-22 07:27:14 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-22 09:06:09 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-22 09:06:09 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-22 11:06:24 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-22 11:06:24 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-23 01:55:39 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-23 01:55:39 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-23 02:58:43 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-23 02:58:43 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-23 04:25:01 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-23 04:25:01 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-23 04:38:36 | bybit_linear | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-23 04:38:37 | bybit_linear | main | connect | wss://stream.bybit.com/v5/public/linear |
| 2026-12-23 07:54:48 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-23 07:54:48 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-23 23:32:15 | binance_futures | aux | start (no disconnect before it) | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-23 23:32:15 | binance_futures | main | start (no disconnect before it) | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-23 23:33:17 | bybit_linear | main | start (no disconnect before it) | wss://stream.bybit.com/v5/public/linear |
| 2026-12-23 23:34:38 | kraken | main | start (no disconnect before it) | wss://ws.kraken.com/v2 |
| 2026-12-24 06:34:46 | bybit_linear | main | start (no disconnect before it) | wss://stream.bybit.com/v5/public/linear |
| 2026-12-24 06:34:46 | kraken | main | start (no disconnect before it) | wss://ws.kraken.com/v2 |
| 2026-12-24 06:34:47 | binance_futures | aux | start (no disconnect before it) | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-24 06:34:47 | binance_futures | main | start (no disconnect before it) | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-24 19:29:00 | binance_futures | aux | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-24 19:29:00 | binance_futures | aux | connect | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-24 19:33:00 | binance_futures | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-24 19:33:00 | binance_futures | main | connect | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-25 04:25:48 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-25 04:25:48 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-25 05:52:47 | kraken | main | disconnect | ConnectionClosedError: no close frame received or sent |
| 2026-12-25 05:52:47 | kraken | main | connect | wss://ws.kraken.com/v2 |
| 2026-12-25 06:56:10 | kraken | main | start (no disconnect before it) | wss://ws.kraken.com/v2 |
| 2026-12-25 06:56:11 | bybit_linear | main | start (no disconnect before it) | wss://stream.bybit.com/v5/public/linear |
| 2026-12-25 06:56:12 | binance_futures | main | start (no disconnect before it) | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-25 06:56:12 | binance_futures | aux | start (no disconnect before it) | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-25 15:10:36 | binance_futures | main | start (no disconnect before it) | wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms/ethusdt@trade/ethusdt@depth@100ms/solusdt@tra |
| 2026-12-25 15:10:36 | binance_futures | aux | start (no disconnect before it) | wss://fstream.binance.com/market/stream?streams=btcusdt@markPrice@1s/btcusdt@forceOrder/ethusdt@markPrice@1s/ethusdt@for |
| 2026-12-25 15:11:38 | bybit_linear | main | start (no disconnect before it) | wss://stream.bybit.com/v5/public/linear |
| 2026-12-25 15:13:00 | kraken | main | start (no disconnect before it) | wss://ws.kraken.com/v2 |

## Outages (depth, no message on the exchange's clock)

| day | series | outages | outage_s | longest_outage_s | available_pct |
|---|---|---|---|---|---|
| 2026-12-18 | binance_futures/BTCUSDT | 2 | 87 | 80 | 99.899 |
| 2026-12-18 | binance_futures/ETHUSDT | 2 | 88 | 80 | 99.898 |
| 2026-12-18 | binance_futures/SOLUSDT | 2 | 88 | 80 | 99.898 |
| 2026-12-18 | bybit_linear/BTCUSDT | 1 | 66 | 66 | 99.924 |
| 2026-12-18 | bybit_linear/ETHUSDT | 1 | 66 | 66 | 99.924 |
| 2026-12-18 | bybit_linear/SOLUSDT | 1 | 66 | 66 | 99.924 |
| 2026-12-18 | kraken/BTC/USD | 1 | 94 | 94 | 99.891 |
| 2026-12-18 | kraken/ETH/USD | 1 | 94 | 94 | 99.891 |
| 2026-12-18 | kraken/SOL/USD | 1 | 95 | 95 | 99.89 |
| 2026-12-19 | binance_futures/BTCUSDT | 2 | 37 | 19 | 99.957 |
| 2026-12-19 | binance_futures/ETHUSDT | 2 | 37 | 19 | 99.957 |
| 2026-12-19 | binance_futures/SOLUSDT | 2 | 37 | 19 | 99.957 |
| 2026-12-19 | bybit_linear/BTCUSDT | 2 | 14 | 9 | 99.984 |
| 2026-12-19 | bybit_linear/ETHUSDT | 2 | 14 | 10 | 99.984 |
| 2026-12-19 | bybit_linear/SOLUSDT | 2 | 14 | 10 | 99.984 |
| 2026-12-20 | binance_futures/BTCUSDT | 3 | 79 | 50 | 99.909 |
| 2026-12-20 | binance_futures/ETHUSDT | 3 | 79 | 50 | 99.909 |
| 2026-12-20 | binance_futures/SOLUSDT | 3 | 79 | 50 | 99.909 |
| 2026-12-20 | bybit_linear/BTCUSDT | 2 | 67 | 65 | 99.922 |
| 2026-12-20 | bybit_linear/ETHUSDT | 2 | 65 | 64 | 99.925 |
| 2026-12-20 | bybit_linear/SOLUSDT | 2 | 65 | 64 | 99.925 |
| 2026-12-20 | kraken/BTC/USD | 2 | 152 | 94 | 99.824 |
| 2026-12-20 | kraken/ETH/USD | 2 | 152 | 94 | 99.824 |
| 2026-12-20 | kraken/SOL/USD | 2 | 152 | 94 | 99.824 |
| 2026-12-21 | bybit_linear/BTCUSDT | 1 | 9 | 9 | 99.99 |
| 2026-12-21 | bybit_linear/ETHUSDT | 1 | 10 | 10 | 99.988 |
| 2026-12-21 | bybit_linear/SOLUSDT | 1 | 8 | 8 | 99.991 |
| 2026-12-22 | bybit_linear/ETHUSDT | 1 | 1 | 1 | 99.999 |
| 2026-12-23 | binance_futures/BTCUSDT | 1 | 109 | 109 | 99.874 |
| 2026-12-23 | binance_futures/ETHUSDT | 1 | 109 | 109 | 99.874 |
| 2026-12-23 | binance_futures/SOLUSDT | 1 | 109 | 109 | 99.874 |
| 2026-12-23 | bybit_linear/BTCUSDT | 1 | 43 | 43 | 99.95 |
| 2026-12-23 | bybit_linear/ETHUSDT | 1 | 44 | 44 | 99.949 |
| 2026-12-23 | bybit_linear/SOLUSDT | 1 | 44 | 44 | 99.949 |
| 2026-12-23 | kraken/BTC/USD | 1 | 74 | 74 | 99.914 |
| 2026-12-23 | kraken/ETH/USD | 1 | 74 | 74 | 99.914 |
| 2026-12-23 | kraken/SOL/USD | 1 | 74 | 74 | 99.914 |
| 2026-12-24 | binance_futures/BTCUSDT | 1 | 7 | 7 | 99.992 |
| 2026-12-24 | binance_futures/ETHUSDT | 1 | 7 | 7 | 99.992 |
| 2026-12-24 | binance_futures/SOLUSDT | 1 | 7 | 7 | 99.992 |
| 2026-12-24 | bybit_linear/BTCUSDT | 1 | 5 | 5 | 99.994 |
| 2026-12-24 | bybit_linear/ETHUSDT | 1 | 6 | 6 | 99.993 |
| 2026-12-24 | bybit_linear/SOLUSDT | 1 | 4 | 4 | 99.995 |
| 2026-12-24 | kraken/BTC/USD | 1 | 6 | 6 | 99.993 |
| 2026-12-24 | kraken/ETH/USD | 1 | 6 | 6 | 99.993 |
| 2026-12-24 | kraken/SOL/USD | 1 | 6 | 6 | 99.993 |
| 2026-12-25 | binance_futures/BTCUSDT | 2 | 5 | 4 | 99.994 |
| 2026-12-25 | binance_futures/ETHUSDT | 2 | 5 | 4 | 99.994 |
| 2026-12-25 | binance_futures/SOLUSDT | 2 | 5 | 4 | 99.994 |
| 2026-12-25 | bybit_linear/BTCUSDT | 1 | 3 | 3 | 99.997 |
| 2026-12-25 | bybit_linear/ETHUSDT | 1 | 2 | 2 | 99.998 |
| 2026-12-25 | bybit_linear/SOLUSDT | 1 | 2 | 2 | 99.998 |
| 2026-12-25 | kraken/BTC/USD | 1 | 3 | 3 | 99.997 |
| 2026-12-25 | kraken/ETH/USD | 1 | 3 | 3 | 99.997 |
| 2026-12-25 | kraken/SOL/USD | 1 | 3 | 3 | 99.997 |
