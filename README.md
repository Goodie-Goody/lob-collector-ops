# lob-collector-ops

Deployment scripts for the [crypto-lob-stream](https://pypi.org/project/crypto-lob-stream/) collector VM (Oracle Cloud, Ubuntu 24.04, Arm).

## Set up or update

```bash
git clone https://github.com/Goodie-Goody/lob-collector-ops.git ~/ops   # first time
cd ~/ops && git pull                                                     # later
bash ~/ops/oracle_setup.sh
```

The script is safe to re-run. It installs crypto-lob-stream 0.9.3, streams 9 series (Binance, Bybit and OKX spot; BTC, ETH and SOL against USDT) to `~/collector/data` as Parquet, and runs a health check every 5 minutes.

## Check health

```bash
~/collector/venv/bin/python ~/collector/check_health.py
```

## Secrets

None are stored here. Keep them as files on the VM only:

- `~/collector/hc_url`: the Healthchecks.io ping URL (optional)
