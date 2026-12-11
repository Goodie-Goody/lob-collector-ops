#!/usr/bin/env bash
# Oracle lob-collector setup: crypto-lob-stream 0.9.3, same 9 series as the
# GCP collector, writing Parquet to local disk. Shipping (Hugging Face / GCS)
# is added in a later step. Safe to re-run.
set -euo pipefail

HOME_DIR=/home/ubuntu
APP=$HOME_DIR/collector
PKG_VERSION=0.9.3

echo "== 1/7 System: UTC clock, packages, journal cap"
sudo timedatectl set-timezone UTC
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv python3-pip chrony >/dev/null
sudo systemctl enable --now chrony >/dev/null 2>&1 || true
sudo mkdir -p /etc/systemd/journald.conf.d
printf '[Journal]\nSystemMaxUse=300M\n' | sudo tee /etc/systemd/journald.conf.d/size.conf >/dev/null
sudo systemctl restart systemd-journald

echo "== 2/7 2 GB swap (guard against memory spikes)"
if ! swapon --show | grep -q /swapfile; then
  sudo fallocate -l 2G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile >/dev/null
  sudo swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi
echo 'vm.swappiness=10' | sudo tee /etc/sysctl.d/99-swappiness.conf >/dev/null
sudo sysctl -q --system

echo "== 3/7 Python venv + crypto-lob-stream==$PKG_VERSION"
mkdir -p "$APP"/{data,logs}
[ -d "$APP/venv" ] || python3 -m venv "$APP/venv"
"$APP/venv/bin/pip" install -q --upgrade pip
"$APP/venv/bin/pip" install -q "crypto-lob-stream==$PKG_VERSION"

echo "== 4/7 Collector script"
cat > "$APP/run_collector.py" <<'PY'
"""lob-collector: crypto-lob-stream on Oracle, 9 series, local Parquet.

Writes status.json every 15 s (last update per series) and pings the
systemd watchdog only while data is actually arriving, so a frozen
process gets restarted automatically.
"""
import json
import os
import socket
import threading
import time
from pathlib import Path

from crypto_lob_stream import LOBStreamer

APP = Path(__file__).resolve().parent
STATUS = APP / "status.json"

SERIES = [
    {"exchange": "binance", "assets": ["BTCUSDT", "ETHUSDT", "SOLUSDT"]},
    {"exchange": "bybit",   "assets": ["BTCUSDT", "ETHUSDT", "SOLUSDT"]},
    {"exchange": "okx",     "assets": ["BTC-USDT", "ETH-USDT", "SOL-USDT"]},
]

started = time.time()
last_seen = {}   # "exchange:ASSET" -> {"depth": t, "trade": t}
counts = {}      # "exchange:ASSET" -> {"depth": n, "trade": n}
lock = threading.Lock()


def _key(rec):
    return f"{rec['exchange']}:{str(rec['asset']).upper().replace('-', '')}"


def _touch(kind):
    def cb(rec):
        k = _key(rec)
        now = time.time()
        with lock:
            last_seen.setdefault(k, {})[kind] = now
            c = counts.setdefault(k, {"depth": 0, "trade": 0})
            c[kind] += 1
    return cb


def sd_notify(msg):
    addr = os.environ.get("NOTIFY_SOCKET")
    if not addr:
        return
    if addr[0] == "@":
        addr = "\0" + addr[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
            s.connect(addr)
            s.sendall(msg.encode())
    except OSError:
        pass


def monitor():
    while True:
        now = time.time()
        with lock:
            snap = {k: dict(v) for k, v in last_seen.items()}
            cnt = {k: dict(v) for k, v in counts.items()}
        newest = max((t for v in snap.values() for t in v.values()), default=0)
        # Ping the watchdog only if something arrived in the last 60 s
        # (or we are still inside the 3-minute startup grace).
        if now - newest < 60 or now - started < 180:
            sd_notify("WATCHDOG=1")
        tmp = STATUS.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "written": now, "started": started,
            "last_seen": snap, "counts": cnt,
        }))
        tmp.replace(STATUS)
        time.sleep(15)


if __name__ == "__main__":
    threading.Thread(target=monitor, daemon=True).start()
    sd_notify("READY=1")
    LOBStreamer(
        exchanges=SERIES,
        output="local",
        output_dir=str(APP / "data"),
        flush_interval=600,
        on_depth=_touch("depth"),
        on_trade=_touch("trade"),
        log_dir=str(APP / "logs"),
    ).run()
PY

echo "== 5/7 Health check script"
cat > "$APP/check_health.py" <<'PY'
"""Health check for lob-collector. Exit 0 = healthy, 1 = problem.

Checks: status.json fresh (<120 s), every series has depth <300 s and
trades <600 s old, a Parquet file written in the last 15 min, disk >10 GB
free. Pings Healthchecks.io if ~/collector/hc_url exists.
"""
import json
import shutil
import sys
import time
import urllib.request
from pathlib import Path

APP = Path(__file__).resolve().parent
EXPECTED = [f"{ex}:{a}" for ex in ("binance", "bybit", "okx")
            for a in ("BTCUSDT", "ETHUSDT", "SOLUSDT")]

now = time.time()
problems = []

try:
    st = json.loads((APP / "status.json").read_text())
except Exception as e:
    st = None
    problems.append(f"status.json unreadable ({e.__class__.__name__}): collector not running?")

if st:
    age = now - st["written"]
    if age > 120:
        problems.append(f"status.json is {age:.0f}s old: collector frozen")
    grace = now - st["started"] < 180
    for k in EXPECTED:
        seen = st["last_seen"].get(k, {})
        for kind, limit in (("depth", 300), ("trade", 600)):
            t = seen.get(kind)
            if t is None:
                if not grace:
                    problems.append(f"{k} {kind}: no data since start")
            elif now - t > limit:
                problems.append(f"{k} {kind}: silent {now - t:.0f}s")

files = [p for p in (APP / "data").rglob("*.parquet")]
recent = [p for p in files if now - p.stat().st_mtime < 900]
if st and now - st["started"] > 900 and not recent:
    problems.append("no Parquet file written in the last 15 min")

free_gb = shutil.disk_usage("/").free / 1e9
if free_gb < 10:
    problems.append(f"disk low: {free_gb:.1f} GB free")

ok = not problems
summary = ("healthy" if ok else "PROBLEM") + \
    f" | files={len(files)} recent15m={len(recent)} disk_free={free_gb:.0f}GB"
print(summary)
for p in problems:
    print("  -", p)

hc = APP / "hc_url"
if hc.exists():
    url = hc.read_text().strip() + ("" if ok else "/fail")
    try:
        body = (summary + "\n" + "\n".join(problems)).encode()
        urllib.request.urlopen(urllib.request.Request(url, data=body), timeout=10)
    except Exception as e:
        print("  (healthchecks ping failed:", e, ")")

sys.exit(0 if ok else 1)
PY

echo "== 6/7 systemd service + 5-minute health timer"
sudo tee /etc/systemd/system/lob-collector.service >/dev/null <<UNIT
[Unit]
Description=crypto-lob-stream collector (Oracle, 9 series)
After=network-online.target
Wants=network-online.target

[Service]
User=ubuntu
WorkingDirectory=$APP
ExecStart=$APP/venv/bin/python $APP/run_collector.py
Restart=always
RestartSec=10
NotifyAccess=main
WatchdogSec=120
MemoryHigh=3500M
MemoryMax=4500M
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
UNIT

sudo tee /etc/systemd/system/lob-health.service >/dev/null <<UNIT
[Unit]
Description=lob-collector health check

[Service]
Type=oneshot
User=ubuntu
ExecStart=$APP/venv/bin/python $APP/check_health.py
UNIT

sudo tee /etc/systemd/system/lob-health.timer >/dev/null <<UNIT
[Unit]
Description=Run lob-collector health check every 5 minutes

[Timer]
OnBootSec=5min
OnUnitActiveSec=5min

[Install]
WantedBy=timers.target
UNIT

sudo systemctl daemon-reload
sudo systemctl enable --now lob-collector.service lob-health.timer

echo "== 7/7 Waiting 60 s, then first check"
sleep 60
systemctl --no-pager --lines=0 status lob-collector.service | head -5
chronyc tracking | grep -E 'Reference|System time' || true
free -h | head -3
"$APP/venv/bin/python" "$APP/check_health.py" || true
echo
echo "Done. Re-check any time with:  ~/collector/venv/bin/python ~/collector/check_health.py"
