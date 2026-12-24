#!/usr/bin/env bash
# Nightly features job, next to the collector but separate from it: its own folder
# (~/features) and Python environment. Does NOT touch or restart the collector.
#   bash ~/ops/features/setup.sh           install or update (no timer)
#   bash ~/ops/features/setup.sh --on      also switch the nightly timer on
#   bash ~/ops/features/setup.sh --off     switch it off
#   bash ~/ops/features/setup.sh --old-on  also build the old days, in the background (--old-off: stop)
#   bash ~/ops/features/setup.sh --rebuild-on 2026-12-23 [2026-12-07]
#                                           rebuild and republish every day before the first date (and
#                                           from the second, if given: the first day of a stretch of
#                                           recording), in the background, after a package change
#                                           (--rebuild-off: stop)
# Nothing is installed while a features job is running or waiting to restart: stop it first.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
APP=$HOME/features
PKG_VERSION=0.14.1

if [ "${1:-}" = "--off" ]; then sudo systemctl disable --now lob-features.timer; echo "nightly features: off"; exit 0; fi

if [ "${1:-}" = "--old-off" ]; then sudo systemctl disable --now lob-features-old.service; echo "old days: stopped (what is done stays done)"; exit 0; fi

if [ "${1:-}" = "--rebuild-off" ]; then sudo systemctl disable --now lob-features-rebuild.service; echo "rebuild: stopped (what is done stays done)"; exit 0; fi
UNTIL=""
if [ "${1:-}" = "--rebuild-on" ]; then
  UNTIL="${2:-}"
  [[ "$UNTIL" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "--rebuild-on needs the first day NOT to rebuild, e.g. 2026-12-23"; exit 1; }
  SINCE="${3:-}"
  [ -z "$SINCE" ] || [[ "$SINCE" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "the second date (first day to rebuild) must look like 2026-12-07"; exit 1; }
  # real calendar dates, read the way old_days.py reads them, and in order
  python3 - "$UNTIL" "$SINCE" <<'PY' || exit 1
import sys
from datetime import date
try:
    until = date.fromisoformat(sys.argv[1])
    since = date.fromisoformat(sys.argv[2]) if sys.argv[2] else None
except ValueError as e:
    sys.exit(f"not a real date: {e}")
if since and since >= until:
    sys.exit("the first day to rebuild must be before the first day NOT rebuilt")
PY
fi

# The nightly timer is held off while this runs, so it can't start the job against a venv and
# scripts being changed; it is switched back on when this ends, however it ends.
if [ "$(systemctl is-active lob-features.timer 2>/dev/null || true)" = active ]; then
  sudo systemctl stop lob-features.timer
  trap 'sudo systemctl start lob-features.timer' EXIT
fi
# Nothing is installed or copied under a features job that is running, or waiting to start
# again after a failure (systemd's "activating"): its package and scripts would change under it.
for unit in lob-features lob-features-old lob-features-rebuild; do
  state=$(systemctl show -p ActiveState --value "$unit.service" 2>/dev/null || true)
  case "$state" in
    active|activating|deactivating|reloading)
      case "$unit" in lob-features) how="sudo systemctl stop lob-features.service, or wait for tonight's run to end";; lob-features-old) how="--old-off";; *) how="--rebuild-off";; esac
      echo "$unit.service is $state: stop it first ($how), so its package and scripts don't change under it"
      exit 1;;
  esac
done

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
# dates the rebuild would refuse (a --since inside a stretch) are refused here, before its unit
# is replaced: a refused run leaves the unit as it was
if [ -n "$UNTIL" ] && [ -n "${SINCE:-}" ]; then
  "$APP/venv/bin/python" "$APP/old_days.py" --rebuild --until "$UNTIL" --since "$SINCE" --plan >/dev/null || exit 1
fi
if [ -n "$UNTIL" ]; then
sudo tee /etc/systemd/system/lob-features-rebuild.service >/dev/null <<UNIT
[Unit]
Description=Rebuild and republish the features of every day before $UNTIL${SINCE:+ from $SINCE} (pauses for the nightly jobs)
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=1d
StartLimitBurst=6

[Service]
Type=exec
User=$(id -un)
WorkingDirectory=$APP
ExecStart=$APP/venv/bin/python $APP/old_days.py --rebuild --until $UNTIL${SINCE:+ --since $SINCE}
Environment=PYTHONUNBUFFERED=1
Restart=on-failure
RestartSec=1h
RestartPreventExitStatus=2
Nice=19
IOSchedulingClass=idle
CPUQuota=100%
MemoryMax=4G
MemorySwapMax=0
OOMPolicy=continue
OOMScoreAdjust=950
TimeoutStartSec=infinity

[Install]
WantedBy=multi-user.target
UNIT
fi
sudo systemctl daemon-reload
if [ -n "$UNTIL" ]; then
  [ -f "$HOME/collector/hf_token_features" ] || { echo "no token: run tools/set_features_token.py first"; exit 1; }
  sudo systemctl enable -q --now lob-features-rebuild.service
fi
if [ "${1:-}" = "--on" ] || [ "${1:-}" = "--old-on" ]; then
  [ -f "$HOME/collector/hf_token_features" ] || { echo "no token: run tools/set_features_token.py first"; exit 1; }
  if [ "$1" = "--on" ]; then sudo systemctl enable -q --now lob-features.timer; fi
  if [ "$1" = "--old-on" ]; then sudo systemctl enable -q --now lob-features-old.service; fi
fi
echo "features job installed; nightly timer: $(systemctl is-enabled -q lob-features.timer 2>/dev/null && echo on || echo off)"
echo "old days: $(systemctl is-active lob-features-old.service 2>/dev/null || true)"
echo "rebuild: $(systemctl is-active lob-features-rebuild.service 2>/dev/null || true)"
