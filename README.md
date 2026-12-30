# lob-collector-ops

Everything that runs the server behind two free datasets on Hugging Face: [Crypto LOB Stream](https://huggingface.co/datasets/Goooddy/crypto-lob-stream) (order books and trades, tick by tick) and [Crypto LOB Features](https://huggingface.co/datasets/Goooddy/crypto-lob-stream-features) (one-minute features). The recording itself is done by the [crypto-lob-stream](https://github.com/Goodie-Goody/crypto-lob-stream) package; this repository installs it, watches it and publishes what it records.

It runs on one small Arm server (Oracle Cloud, Ubuntu 24.04): 41 series from 8 feeds, around the clock.

| When (UTC) | What | Code |
|---|---|---|
| Always | 10 recorder processes write Parquet to `~/collector/data` | `collector/run_collector.py` |
| Every 5 minutes | Health check | `collector/check_health.py` |
| 00:30 | Raw upload: merge the day, check it, publish it | `collector/upload_daily.py` |
| 01:15 | Features: wait for the raw upload, build, check, publish | `features/features_daily.py` |
| Sundays 05:07 | Reboot, only if Ubuntu needs one for updates and no upload or features job is running (at most one a week) | `collector/reboot_if_needed.sh` |
| Only when set up by hand | Rebuild of earlier days after a package change; off when done | `features/old_days.py --rebuild` |

The recorder comes first: no other job ever stops or restarts it, and the features jobs run at the lowest priority. Files are written every 2 minutes, and each group is its own process (`lob-collector@GROUP`), so trouble in one leaves the rest alone.

## Set up or update

```bash
git clone https://github.com/Goodie-Goody/lob-collector-ops.git ~/ops   # first time
cd ~/ops && git pull                                                     # later
bash ~/ops/oracle_setup.sh      # recorder, health check, raw upload
bash ~/ops/features/setup.sh    # features
```

Both are safe to run again. **`oracle_setup.sh` restarts the feeds**, one group at a time, 20 seconds apart; `features/setup.sh` restarts nothing.

**Add or remove series** in `collector/series.json`, then run `oracle_setup.sh`. Keep each exchange and asset in only one group. Bybit spot allows 10 topics per subscription and each coin takes 2, so put at most 5 coins in a group.

## Second recorder

A second server (`lob-backup`, at a different provider from lob-collector) records the same series, so gaps in the main recording can be filled from it. It records only: no Hugging Face token, no upload and no features job.

```bash
git clone https://github.com/Goodie-Goody/lob-collector-ops.git ~/ops
bash ~/ops/oracle_setup.sh --second
```

`--second` is remembered in `~/collector/role`, so later runs (`cd ~/ops && git pull && bash oracle_setup.sh`) keep it. In that role the setup:

- refuses to run while `~/collector/hf_token` or `~/collector/hf_token_features` exists, or while an upload or features job is still set up there (switch those off first), and installs no upload job;
- checks for a reboot on **Wednesdays** at 05:07 UTC, so the two servers are never down on the same morning;
- runs `prune_by_space.py` daily at 02:00 UTC: when the raw files pass the limit in `~/collector/prune_gb` (50 GB if there is no such file), it deletes the oldest whole days. Today and yesterday are always kept.

`features/setup.sh` refuses to run on a second recorder. Setting a server up as the main recorder again removes the clean-up first, since it deletes days without checking they are uploaded. Notifications work the same way as on the main one, once `~/collector/ntfy_topic` is in place; their titles carry the server's name.

Before installing anything, the setup checks from the server that every exchange answers, and stops if one can't be reached or says the location is restricted: some locations are blocked. To check by hand:

```bash
for u in https://api.binance.com/api/v3/ping https://fapi.binance.com/fapi/v1/ping https://api.bybit.com/v5/market/time https://www.okx.com/api/v5/public/time https://api.exchange.coinbase.com/time https://api.kraken.com/0/public/Time; do printf '%-45s %s\n' "$u" "$(curl -s -m 10 "$u" | head -c 80)"; done
```

### How big raw messages would be

`tools/measure_raw.py` records one group with the raw messages kept, into a folder of its own, and reports each table's size per day (Parquet as the recorder writes it) and the most memory it used. Messages wait in memory until each flush (every 120 s), so keeping them costs memory as well as disk: compare the peak with the group's memory without them (`anon` in its `memory.stat`). Run it on the second recorder, never on lob-collector:

```bash
nohup ~/collector/venv/bin/python ~/ops/tools/measure_raw.py bybit_b ~/raw-test > ~/raw-test.log 2>&1 &
tail -f ~/raw-test.log
```

It uses the live recorder's settings and runs for an hour and a minute by default, the least it allows: one checkpoint interval, with time for the checkpoint to finish. Checkpoints are counted from the data and scaled to the 24 a day. It refuses a folder inside `~/collector/data`, and fails, with no figures, if no raw messages or no complete checkpoint were written, or if it is stopped early. Delete `~/raw-test` afterwards.

## Check that all is well

```bash
~/collector/venv/bin/python ~/collector/check_health.py      # now
journalctl -u lob-features --since today                     # last night's features
cd ~ && ~/collector/venv/bin/python ~/tools/gap_report.py --local-root ~/collector/data --since 2026-12-11T14:00 --until 2026-12-11T15:30
```

The gap report covers every series found on disk and writes `gap_report_silences.csv` and `gap_report_summary.csv`.

## Raw upload

`upload_daily.py` merges each finished day into one Parquet file per series, writes a data-quality report and a list of SHA-256 checksums, and uploads them under `v2/` in one commit. It then checks that every file arrived with the right size and checksum; if not, the day is tried again the next night. Raw files are deleted only for confirmed days older than 5 days.

```bash
~/collector/venv/bin/python ~/collector/upload_daily.py --check-token
~/collector/venv/bin/python ~/collector/upload_daily.py --dry-run --day 2026-12-11
```

## Features

`features_daily.py` builds one series at a time, using at most one core and 4 GB. It lives in `~/features` with its own Python environment. A series is left out of a day if its book was never valid, was crossed over 1% of the time, or sat further from the trades than both 5 bps and its own spread.

```bash
bash ~/ops/features/setup.sh --on     # switch the nightly timer on (--off: off)
flock -s ~/collector/jobs.lock ~/features/venv/bin/python ~/features/features_daily.py --day 2026-12-16 --no-upload   # build a day, publish nothing (under the jobs lock, so no reboot cuts it short)
```

**Old days.** `old_days.py` does the same from the raw files on Hugging Face, deleting each download after use. It stands still from 00:15 to 01:20 and while either nightly job is running, and carries on where it was after a stop or a reboot.

```bash
bash ~/ops/features/setup.sh --old-on                                  # start (--old-off: stop)
~/features/venv/bin/python ~/features/old_days.py --plan               # what is left; does nothing
~/features/venv/bin/python ~/features/old_days.py --check 2026-12-16   # built from Hugging Face = built from our own files?
journalctl -u lob-features-old -f
```

**Rebuilding after a package change.** The same job builds every earlier day again with the new package, newest stretch first, publishing a day at a time. `--compare` shows what a rebuild changes before anything is replaced; `--verify` checks every day as published once it is done: built by this package, each series in the day's quality file, every published file there with 1,440 rows, no book crossed beyond the limit, and nothing withheld still published. It only reads.

```bash
bash ~/ops/features/setup.sh                                            # install the new package; starts nothing
~/features/venv/bin/python ~/features/old_days.py --compare 2026-12-07  # what a rebuild changes, on a fixed sample, before anything is replaced
bash ~/ops/features/setup.sh --rebuild-on 2026-12-23                    # rebuild every day before this one, starting now
~/features/venv/bin/python ~/features/old_days.py --rebuild --until 2026-12-23 --plan     # what is left
journalctl -u lob-features-rebuild -f
~/features/venv/bin/python ~/features/old_days.py --rebuild --until 2026-12-23 --verify   # once done: every day as published
bash ~/ops/features/setup.sh --rebuild-off                              # then switch it off
```

Switch the rebuild off once it is verified. Left on, it starts again at every boot, and after the next package change it would rebuild and replace every day by itself.

## Dataset cards

Edit `dataset/CARD.md`, `DATA_DICTIONARY.md` or `features/CARD.md`, then publish all three. It needs both Hugging Face tokens (see [Secrets](#secrets)):

```bash
~/collector/venv/bin/python ~/ops/tools/update_card.py
```

`tools/backfill_manifests.py` writes checksum lists for days published before there were any. `tools/fix_okx_funding.py` corrected the OKX funding times recorded before crypto-lob-stream 0.12.4.

## Checks against other recordings

The datasets are compared with independent recordings of the same markets. The rules for each comparison
are written in [docs/](docs/) before its data is downloaded: [second recording](docs/SECOND_RECORDING.md).

The comparison runs on a laptop, never on the server, and only its numbers are published: the other
recordings' data is not ours to share. CryptoHFTData's part, with the key in the environment:

```bash
export CRYPTOHFTDATA_API_KEY=...            # fish: set -x CRYPTOHFTDATA_API_KEY ...
python compare/cryptohftdata.py --out ~/second-recording/cryptohftdata
python compare/to_raw.py --cryptohftdata ~/second-recording/cryptohftdata --out ~/second-recording/theirs-raw
```

The first downloads 18 to 26 Dec 2026 for Binance and Bybit perpetuals and Kraken (BTC, ETH, SOL), after
checking that every symbol exists, and lists any missing hour in `missing.csv`. The second turns the files
into our raw tables, so both recordings go through the same export and feature build.

## Notifications

Alerts are **phone notifications through [ntfy](https://ntfy.sh)**, not emails.

| From | When |
|---|---|
| Raw upload | Every night: what was uploaded, any series under 99.9% coverage, current health. Also if it fails |
| Features | Every night: how many series were published, any left out. Also if it fails |
| Old days | Every 10 days done, at the end, or if it stops on an error |
| Recorder health | When an exchange fails two checks in a row (10 minutes), and when everything is fine again. No message for an exchange that is down for maintenance it announced, until 30 minutes after the announced end |

Test builds (`--no-upload`, `--dry-run`, `--check`) send nothing.

Kraken's and OKX's maintenance is read automatically. For any other exchange, add it to `collector/maintenance.json` (UTC), then on the server: `cd ~/ops && git pull && cp collector/maintenance.json ~/collector/maintenance.new && mv ~/collector/maintenance.new ~/collector/maintenance.json`. No restart needed.

Subscribe once on each phone:

1. On the server, show the topic name: `cat ~/collector/ntfy_topic`. It works like a password, so don't share it.
2. In the ntfy app tap **+**, type that name exactly, leave the server as `ntfy.sh`, and allow notifications.
3. Test it: `~/collector/venv/bin/python ~/collector/notify.py --test`. "sent" only means ntfy accepted the message, so check that it reaches the phone.

Email is optional and not set up: ntfy forwards a copy to the address in `~/collector/mail_to` if that file exists. Gmail is used only if there is no `ntfy_topic` file.

## Secrets

None are stored here. They are files on the server only:

| File in `~/collector` | What |
|---|---|
| `hf_token` | Hugging Face token that can write to the raw dataset only |
| `hf_token_features` | a second one, for the features dataset only. Save it with `~/collector/venv/bin/python ~/ops/tools/set_features_token.py`, which never shows it |
| `ntfy_topic` | the ntfy topic name; keep it long and random |
| `hc_url` | Healthchecks.io ping URL (optional) |
| `mail_to`, `mail_from`, `mail_pass` | email copies of alerts (optional) |

## Tests

Every pull request runs the real jobs end to end on three made-up days, against a fake Hugging Face: waiting for the raw upload, a damaged upload, a crash, a damaged download. No network, no token.

```bash
pip install "../crypto-lob-stream[features]" pyarrow pytest    # a checkout of the package next to this folder
pytest tests                                                        # about two minutes
```

## Licence

The code in this repository is MIT (see [LICENSE](LICENSE)). The **data** it publishes is not: both Hugging Face datasets are CC BY-NC-SA 4.0, non-commercial use only.
