# lob-collector-ops

Deployment scripts for the [crypto-lob-stream](https://pypi.org/project/crypto-lob-stream/) collector VM (Oracle Cloud, Ubuntu 24.04, Arm).

## Set up or update

```bash
git clone https://github.com/Goodie-Goody/lob-collector-ops.git ~/ops   # first time
cd ~/ops && git pull                                                     # later
bash ~/ops/oracle_setup.sh
```

The script is safe to re-run; it restarts the feeds one group at a time, 20 seconds apart. It installs crypto-lob-stream 0.12.2 (with uvloop, the faster event loop) and runs one collector process per group (41 series, 8 exchanges, 10 groups; Bybit spot allows at most 10 topics per subscription, 2 per coin, so at most 5 coins per group) in `collector/series.json` (systemd unit `lob-collector@GROUP`), writing Parquet to `~/collector/data`. Files are flushed every `flush_interval` seconds (120 by default). A health check runs every 5 minutes.

To add or remove series, edit `collector/series.json` and run the setup again. Keep each exchange+asset in only one group.

## Check health

```bash
~/collector/venv/bin/python ~/collector/check_health.py
```

## Gap report

```bash
cd ~ && ~/collector/venv/bin/python ~/tools/gap_report.py --local-root ~/collector/data --since 2026-12-11T14:00 --until 2026-12-11T15:30
```

It covers every series found on disk and writes `gap_report_silences.csv` and `gap_report_summary.csv`.

## Daily Hugging Face upload

At 00:30 UTC, `upload_daily.py` merges each finished day into one zstd Parquet file per series, writes a coverage CSV, writes a manifest of SHA-256 checksums, uploads them to `Goooddy/crypto-lob-stream` under `v2/` in one commit, and checks every file arrived with the same size and checksum as Hugging Face reports it (otherwise the day is retried the next night). `tools/backfill_manifests.py` writes manifests for days published before this existed. Raw files are deleted only for confirmed days older than 5 days.

```bash
~/collector/venv/bin/python ~/collector/upload_daily.py --check-token
~/collector/venv/bin/python ~/collector/upload_daily.py --dry-run --day 2026-12-11
```

## Nightly features

`features/features_daily.py` builds per-minute features for every series with crypto-lob-stream and publishes them to [`Goooddy/crypto-lob-stream-features`](https://huggingface.co/datasets/Goooddy/crypto-lob-stream-features). It starts at 01:15 UTC, waits until the raw upload is confirmed, then builds one series at a time (at most one core and 4 GB, lowest priority). It lives in `~/features` with its own Python environment, only reads the collector's files, and never restarts the collector.

```bash
bash ~/ops/features/setup.sh          # install or update
bash ~/ops/features/setup.sh --on     # switch the nightly timer on (--off: off)
~/features/venv/bin/python ~/features/features_daily.py --day 2026-12-16 --no-upload   # build a day, publish nothing
journalctl -u lob-features --since today
```

**Old days** (before 16 Dec 2026): `features/old_days.py` does the same from the raw files on Hugging Face, one series at a time, deleting each download after use. It runs in the background for a few days, stands still for the nightly jobs (00:15 to 01:20 UTC, and while either is running) and carries on where it was after a stop or reboot.

```bash
~/features/venv/bin/python ~/features/old_days.py --plan               # days, series, GB; does nothing
~/features/venv/bin/python ~/features/old_days.py --check 2026-12-16   # built from Hugging Face = built from our own files?
bash ~/ops/features/setup.sh --old-on                                  # start (--old-off: stop)
journalctl -u lob-features-old -f
```

A series is withheld if its book was never valid, was crossed over 1% of the time, or sat further from the trades than both 5 bps and its own spread.

## Notifications

Sent through [ntfy](https://ntfy.sh) if `~/collector/ntfy_topic` exists (also forwarded to `mail_to` if that file exists), otherwise through Gmail SMTP.


- After each daily upload (00:30 UTC): what was uploaded, any series under 99.9% coverage, and current health. Also sent if the upload fails.
- Health problems: one email after two failing checks in a row (10 min), and one when it recovers.

Test with `~/collector/venv/bin/python ~/collector/notify.py --test`.

## Secrets

None are stored here. Keep them as files on the VM only:

- `~/collector/hc_url`: the Healthchecks.io ping URL (optional)
- `~/collector/ntfy_topic`: the ntfy topic name (keep it long and random; anyone who knows it can read the alerts)
- `~/collector/mail_to`: address that ntfy forwards alerts to (optional)
- `~/collector/mail_from`, `mail_pass`: only for the Gmail SMTP fallback
- `~/collector/hf_token`: a fine-grained Hugging Face token with write access to the dataset only
- `~/collector/hf_token_features`: a second fine-grained token, for `Goooddy/crypto-lob-stream-features` only. Save it with `~/collector/venv/bin/python ~/ops/tools/set_features_token.py`, which never shows it
