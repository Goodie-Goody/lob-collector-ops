#!/usr/bin/env bash
# Reboot when Ubuntu says it needs one (a new kernel or system library), but only when no
# upload or features job is running or waiting to start again: they pick up where they left
# off, but a reboot mid-upload would only cost a retry. Run daily by lob-reboot.timer, early
# morning after the nightly jobs. The recorder starts again by itself at boot; the minute or
# so it is down is recorded in the gaps table like any other outage.
set -u
FLAG=${REBOOT_FLAG:-/var/run/reboot-required}
SYSTEMCTL=${SYSTEMCTL:-systemctl}
APP=${APP:-/home/ubuntu/collector}

[ -f "$FLAG" ] || { echo "no restart needed"; exit 0; }
for unit in lob-upload lob-features lob-features-old lob-features-rebuild; do
  state=$("$SYSTEMCTL" show -p ActiveState --value "$unit.service" 2>/dev/null || true)
  case "$state" in
    active|activating|deactivating|reloading) echo "$unit is $state: not rebooting today"; exit 0;;
  esac
done
why=$(sort -u "$FLAG.pkgs" 2>/dev/null | tr '\n' ' ')
why=${why:-updates}
echo "rebooting for: $why"
# a word to the phone first; never a reason not to reboot
(cd "$APP" 2>/dev/null && "$APP/venv/bin/python" -c 'import sys, notify; notify.send("Oracle rebooting for updates", sys.argv[1])' \
   "Restart needed for: $why. The recorder starts again by itself; the gap is recorded.") || true
exec "$SYSTEMCTL" reboot
