#!/usr/bin/env bash
# Nightly features job, next to the collector but separate from it: its own folder
# (~/features) and Python environment. Does NOT touch or restart the collector.
#   bash ~/ops/features/setup.sh           install or update (no timer)
#   bash ~/ops/features/setup.sh --on      also switch the nightly timer on
#   bash ~/ops/features/setup.sh --off     switch it off
#   bash ~/ops/features/setup.sh --old-on  also build the old days, in the background (--old-off: stop)
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
APP=$HOME/features
PKG_VERSION=0.14.1

if [ "${1:-}" = "--off" ]; then sudo systemctl disable --now lob-features.timer; echo "nightly features: off"; exit 0; fi

if [ "${1:-}" = "--old-off" ]; then sudo systemctl disable --now lob-features-old.service; echo "old days: stopped (what is done stays done)"; exit 0; fi

mkdir -p "$APP"
[ -d "$APP/venv" ] || python3 -m venv "$APP/venv"
"$APP/venv/bin/pip" install -q --upgrade pip
"$APP/venv/bin/pip" install -q "crypto-lob-stream[features]==$PKG_VERSION" "huggingface_hub>=0.25"
cp "$HERE/features_daily.py" "$HERE/old_days.py" "$HERE/schema.json" "$APP/"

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
sudo tee /etc/systemd/system/lob-features-old.service >/dev/null <<UNIT
[Unit]
Description=Features for the old days, from the raw files on Hugging Face (pauses for the nightly jobs)
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=1d
StartLimitBurst=6

[Service]
Type=exec
User=$(id -un)
WorkingDirectory=$APP
ExecStart=$APP/venv/bin/python $APP/old_days.py
Environment=PYTHONUNBUFFERED=1
Restart=on-failure
RestartSec=1h
Nice=19
IOSchedulingClass=idle
CPUQuota=100%
MemoryMax=4G
MemorySwapMax=0
OOMPolicy=continue
OOMScoreAdjust=950

[Install]
WantedBy=multi-user.target
UNIT
sudo systemctl daemon-reload
if [ "${1:-}" = "--on" ] || [ "${1:-}" = "--old-on" ]; then
  [ -f "$HOME/collector/hf_token_features" ] || { echo "no token: run tools/set_features_token.py first"; exit 1; }
  if [ "$1" = "--on" ]; then sudo systemctl enable -q --now lob-features.timer; fi
  if [ "$1" = "--old-on" ]; then sudo systemctl enable -q --now lob-features-old.service; fi
fi
echo "features job installed; nightly timer: $(systemctl is-enabled -q lob-features.timer 2>/dev/null && echo on || echo off)"
echo "old days: $(systemctl is-active lob-features-old.service 2>/dev/null || true)"
