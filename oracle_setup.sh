#!/usr/bin/env bash
# Oracle lob-collector setup: crypto-lob-stream, one process per group
# in collector/series.json, writing Parquet to local disk. Safe to re-run:
# after editing series.json, run `git pull && bash oracle_setup.sh` again.
#
#   bash oracle_setup.sh            the main recorder (lob-collector): records and uploads
#   bash oracle_setup.sh --second   a second recorder (lob-backup): records only, see below
#
# A second recorder keeps its own copy of the same series, to fill gaps in the main one.
# It uploads nothing and holds no Hugging Face token, checks for a reboot on another day
# than the main one, and deletes its oldest days when the disk fills (prune_by_space.py).
# The role is remembered in ~/collector/role, so a later re-run keeps it.
set -euo pipefail

REPO="$(cd "$(dirname "$0")" && pwd)"
HOME_DIR=${LOB_HOME:-/home/ubuntu}     # LOB_HOME only for the tests: they stop before anything is installed
APP=$HOME_DIR/collector
PKG_VERSION=0.14.1

ROLE=main
[ -f "$APP/role" ] && ROLE=$(cat "$APP/role")
case "${1:-}" in
  --second) ROLE=second ;;
  "") ;;
  *) echo "unknown option: $1 (only --second)"; exit 2 ;;
esac
case "$ROLE" in
  main) REBOOT_DAY=Sun ;;
  second) REBOOT_DAY=Wed ;;      # never the same morning as the main recorder
  *) echo "$APP/role says '$ROLE': it must be main or second"; exit 2 ;;
esac
if [ "$ROLE" = second ]; then
  # checked before anything is installed or changed: this server must hold no token, publish
  # nothing and be in the middle of no upload. Nothing is stopped or removed for you here.
  for t in hf_token hf_token_features; do
    if [ -f "$APP/$t" ]; then
      echo "a second recorder holds no Hugging Face token: remove $APP/$t first"; exit 1
    fi
  done
  # Set up = running now (starting or stopping too), or enabled to start by itself. A static unit (no [Install]: the upload and
  # nightly features services, started by their timers) says "static" to is-enabled, which is not
  # "enabled": it counts only while it runs, so switching its timer off is enough.
  for unit in lob-upload.timer lob-upload.service lob-features.timer lob-features.service \
              lob-features-old.service lob-features-rebuild.service; do
    # the state itself, not is-active: a oneshot job that is running says "activating", which
    # is-active doesn't count as active
    state=$(systemctl show -p ActiveState --value "$unit" 2>/dev/null)
    case "$state" in active|activating|deactivating|reloading|refreshing) running=yes ;; *) running= ;; esac
    if [ -n "$running" ] || [ "$(systemctl is-enabled "$unit" 2>/dev/null)" = enabled ]; then
      echo "$unit is still set up here: a second recorder runs no upload or features job."
      echo "Let a running job finish, then switch it off (features/setup.sh --off, --old-off, --rebuild-off;"
      echo "for the upload: sudo systemctl disable --now lob-upload.timer; a job still running after its timer"
      echo "is off: sudo systemctl stop $unit), and run this again."
      exit 1
    fi
  done
  # A new server's exchange access, before anything is installed: some locations are blocked (Binance
  # answers "restricted location"), and a recorder that can't reach every exchange is no second copy.
  bad=""
  for u in https://api.binance.com/api/v3/ping https://fapi.binance.com/fapi/v1/ping \
           https://api.bybit.com/v5/market/time https://www.okx.com/api/v5/public/time \
           https://api.exchange.coinbase.com/time https://api.kraken.com/0/public/Time; do
    reply=$(curl -s -m 15 -w '\n%{http_code}' "$u" 2>/dev/null) || reply=$'\n000'
    code=${reply##*$'\n'}
    if [ "$code" != 200 ] || grep -qi "restricted" <<<"$reply"; then
      bad="$bad\n   $u (HTTP $code)"
    fi
  done
  if [ -n "$bad" ]; then
    echo -e "these exchanges can't be reached from this server:$bad"
    echo "A second recorder needs all of them: check the location, then run this again."
    exit 1
  fi
  echo "== every exchange answers"
fi
echo "== role: $ROLE"

echo "== 1/6 System: UTC clock, packages, journal cap"
sudo timedatectl set-timezone UTC
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv python3-pip chrony >/dev/null
sudo systemctl enable --now chrony >/dev/null 2>&1 || true
sudo mkdir -p /etc/systemd/journald.conf.d
printf '[Journal]\nSystemMaxUse=300M\n' | sudo tee /etc/systemd/journald.conf.d/size.conf >/dev/null
sudo systemctl restart systemd-journald

echo "== 2/6 2 GB swap"
if ! swapon --show | grep -q /swapfile; then
  sudo fallocate -l 2G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile >/dev/null
  sudo swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi
echo 'vm.swappiness=10' | sudo tee /etc/sysctl.d/99-swappiness.conf >/dev/null
sudo sysctl -q --system

echo "== 3/6 Python venv + crypto-lob-stream==$PKG_VERSION"
mkdir -p "$APP"/{data,logs}
echo "$ROLE" > "$APP/role"
touch "$APP/jobs.lock"     # shared by the upload and features jobs, exclusive for a reboot
# held shared until this script ends, so a reboot for updates can't land while packages,
# files or units are changed
exec 8<"$APP/jobs.lock"
flock -s 8
[ -d "$APP/venv" ] || python3 -m venv "$APP/venv"
"$APP/venv/bin/pip" install -q --upgrade pip
"$APP/venv/bin/pip" install -q "crypto-lob-stream[fast]==$PKG_VERSION" "huggingface_hub>=0.25"

echo "== 4/6 Collector files from the repo"
cp "$REPO/collector/run_collector.py" "$REPO/collector/check_health.py" "$REPO/collector/upload_daily.py" "$REPO/collector/notify.py" "$REPO/collector/maintenance.py" "$REPO/collector/prune_by_space.py" "$REPO/collector/series.json" "$APP/"
cp "$REPO/collector/maintenance.json" "$APP/maintenance.new" && mv "$APP/maintenance.new" "$APP/maintenance.json"     # in one go: the health check may be reading it
mkdir -p "$HOME_DIR/tools"
cp "$REPO/tools/gap_report.py" "$HOME_DIR/tools/"
COLLECTOR_GROUPS=$("$APP/venv/bin/python" -c "import json;print(' '.join(json.load(open('$APP/series.json'))['groups']))")
echo "   groups: $COLLECTOR_GROUPS"

echo "== 5/6 systemd units"
# Retire the single-process service from the first setup, if present.
if systemctl list-unit-files lob-collector.service >/dev/null 2>&1 && \
   [ -f /etc/systemd/system/lob-collector.service ]; then
  sudo systemctl disable --now lob-collector.service || true
  sudo rm -f /etc/systemd/system/lob-collector.service
  rm -f "$APP/status.json"
fi

sudo tee /etc/systemd/system/lob-collector@.service >/dev/null <<UNIT
[Unit]
Description=crypto-lob-stream collector, group %i
After=network-online.target
Wants=network-online.target

[Service]
User=ubuntu
WorkingDirectory=$APP
ExecStart=$APP/venv/bin/python $APP/run_collector.py %i
Restart=always
RestartSec=10
NotifyAccess=main
WatchdogSec=120
MemoryHigh=1500M
MemoryMax=2500M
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

if [ "$ROLE" = main ]; then
# a server that was a second recorder before: its clean-up deletes days without checking they are
# uploaded, so it goes before the upload job comes (the service too, in case it is running now)
sudo systemctl disable --now lob-prune.timer lob-prune.service >/dev/null 2>&1 || true
sudo rm -f /etc/systemd/system/lob-prune.service /etc/systemd/system/lob-prune.timer
sudo tee /etc/systemd/system/lob-upload.service >/dev/null <<UNIT
[Unit]
Description=lob-collector daily Hugging Face upload
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
User=ubuntu
WorkingDirectory=$APP
ExecStart=/usr/bin/flock -s $APP/jobs.lock $APP/venv/bin/python $APP/upload_daily.py
Nice=10
CPUQuota=100%
MemoryMax=6G
UNIT

sudo tee /etc/systemd/system/lob-upload.timer >/dev/null <<UNIT
[Unit]
Description=Upload yesterday's data to Hugging Face at 00:30 UTC

[Timer]
OnCalendar=*-*-* 00:30:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
UNIT
else
# a second recorder never uploads: take away any upload job a main setup left behind
sudo systemctl disable --now lob-upload.timer >/dev/null 2>&1 || true
sudo rm -f /etc/systemd/system/lob-upload.service /etc/systemd/system/lob-upload.timer

# ...and nothing else deletes its files, so the oldest days go when the disk fills
sudo tee /etc/systemd/system/lob-prune.service >/dev/null <<UNIT
[Unit]
Description=Delete the oldest days of raw files when they pass the limit in ~/collector/prune_gb

[Service]
Type=oneshot
User=ubuntu
WorkingDirectory=$APP
ExecStart=$APP/venv/bin/python $APP/prune_by_space.py
Nice=10
UNIT

sudo tee /etc/systemd/system/lob-prune.timer >/dev/null <<UNIT
[Unit]
Description=Check the second recorder's disk use daily at 02:00 UTC

[Timer]
OnCalendar=*-*-* 02:00:00 UTC
Persistent=true

[Install]
WantedBy=timers.target
UNIT
fi

# Reboot when Ubuntu needs one (new kernel, say), early morning after the nightly jobs and
# only when none is running: see collector/reboot_if_needed.sh.
# runs as root, so its script is a root-owned copy outside the collector's folder
sudo install -o root -g root -m 755 "$REPO/collector/reboot_if_needed.sh" /usr/local/sbin/lob-reboot-if-needed
sudo tee /etc/systemd/system/lob-reboot.service >/dev/null <<UNIT
[Unit]
Description=Reboot for system updates if needed and no upload or features job is running
# at shutdown, stopped after the jobs: until then it holds their lock, so none starts on the way down
Before=lob-upload.service lob-features.service lob-features-old.service lob-features-rebuild.service

[Service]
Type=oneshot
TimeoutStartSec=15min
Environment=APP=$APP
Environment=NOTIFY_USER=$(id -un)
ExecStart=/bin/bash /usr/local/sbin/lob-reboot-if-needed
UNIT

sudo tee /etc/systemd/system/lob-reboot.timer >/dev/null <<UNIT
[Unit]
Description=Check weekly ($REBOOT_DAY 05:07 UTC) whether a reboot for updates is due (at most one a week)

[Timer]
OnCalendar=$REBOOT_DAY *-*-* 05:07:00 UTC
Persistent=false

[Install]
WantedBy=timers.target
UNIT

sudo systemctl daemon-reload
# Stop groups that are no longer in series.json.
for unit in $(systemctl list-units --all --plain --no-legend 'lob-collector@*' | awk '{print $1}'); do
  g=${unit#lob-collector@}; g=${g%.service}
  if ! grep -qw "$g" <<<"$COLLECTOR_GROUPS"; then
    sudo systemctl disable --now "$unit" || true
    rm -f "$APP/status-$g.json"
  fi
done
# One group at a time, 20 s apart: each feed is off for a few seconds, never all at once.
n=0
for g in $COLLECTOR_GROUPS; do
  [ $n -eq 0 ] || sleep 20
  n=$((n + 1))
  sudo systemctl enable -q "lob-collector@$g.service"
  sudo systemctl restart "lob-collector@$g.service"
  echo "   restarted $g ($n)"
done
sudo systemctl enable -q --now lob-health.timer
sudo systemctl enable -q --now lob-reboot.timer
echo "   reboot for updates: when needed, $REBOOT_DAY 05:07 UTC, never during a nightly job"
if [ "$ROLE" = second ]; then
  sudo systemctl enable -q --now lob-prune.timer
  echo "   no upload (second recorder); oldest days deleted above $(cat "$APP/prune_gb" 2>/dev/null || echo 50) GB, daily 02:00 UTC"
elif [ -f "$APP/hf_token" ]; then
  sudo systemctl enable -q --now lob-upload.timer
  echo "   daily upload: on (00:30 UTC)"
else
  echo "   daily upload: off until ~/collector/hf_token exists (then re-run this script)"
fi

echo "== 6/6 Waiting 60 s, then first check"
sleep 60
systemctl --no-pager list-units 'lob-collector@*' --plain --no-legend | awk '{print "   " $1, $3, $4}'
echo "   CPUs: $(nproc)  RAM: $(free -h | awk '/Mem:/{print $2}')"
chronyc tracking | grep -E 'System time' || true
"$APP/venv/bin/python" "$APP/check_health.py" || true
echo
echo "Health any time:  ~/collector/venv/bin/python ~/collector/check_health.py"
