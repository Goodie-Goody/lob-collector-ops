#!/usr/bin/env bash
# Nightly features job, next to the collector but separate from it: its own folder
# (~/features) and Python environment. Does NOT touch or restart the collector.
#   bash ~/ops/features/setup.sh           install or update (no timer)
#   bash ~/ops/features/setup.sh --on      also switch the nightly timer on
#   bash ~/ops/features/setup.sh --off     switch it off
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
APP=$HOME/features
PKG_VERSION=0.12.1

if [ "${1:-}" = "--off" ]; then sudo systemctl disable --now lob-features.timer; echo "nightly features: off"; exit 0; fi

mkdir -p "$APP"
[ -d "$APP/venv" ] || python3 -m venv "$APP/venv"
"$APP/venv/bin/pip" install -q --upgrade pip
"$APP/venv/bin/pip" install -q "crypto-lob-stream[features]==$PKG_VERSION" "huggingface_hub>=0.25"
cp "$HERE/features_daily.py" "$HERE/schema.json" "$APP/"

sudo tee /etc/systemd/system/lob-features.service >/dev/null <<UNIT
[Unit]
Description=Nightly order-book features for Hugging Face
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
User=$(id -un)
WorkingDirectory=$APP
ExecStart=$APP/venv/bin/python $APP/features_daily.py
Environment=PYTHONUNBUFFERED=1
# The collector always comes first: lowest priority, one core at most, 4 GB at most.
# If a series goes over, only its own process is killed.
Nice=19
IOSchedulingClass=idle
CPUQuota=100%
MemoryMax=4G
MemorySwapMax=0
OOMPolicy=continue
OOMScoreAdjust=900
TimeoutStartSec=infinity
UNIT
sudo tee /etc/systemd/system/lob-features.timer >/dev/null <<UNIT
[Unit]
Description=Build yesterday's features after the raw upload (the job itself waits for it)

[Timer]
OnCalendar=*-*-* 01:15:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
UNIT
sudo systemctl daemon-reload
if [ "${1:-}" = "--on" ]; then
  [ -f "$HOME/collector/hf_token_features" ] || { echo "no token: run tools/set_features_token.py first"; exit 1; }
  sudo systemctl enable -q --now lob-features.timer
fi
echo "features job installed; nightly timer: $(systemctl is-enabled -q lob-features.timer 2>/dev/null && echo on || echo off)"
