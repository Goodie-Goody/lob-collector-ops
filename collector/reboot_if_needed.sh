#!/usr/bin/env bash
# Reboot when Ubuntu says it needs one (a new kernel or system library), but only when no
# upload or features job is running or waiting to start again: they pick up where they left
# off, but a reboot mid-upload would only cost a retry. Run weekly by lob-reboot.timer (Sundays,
# early morning after the nightly jobs), so there is at most one such gap a week. The recorder starts again by itself at boot; the minute or
# so it is down is recorded in the gaps table like any other outage.
set -u
FLAG=${REBOOT_FLAG:-/var/run/reboot-required}
SYSTEMCTL=${SYSTEMCTL:-systemctl}
APP=${APP:-/home/ubuntu/collector}
LOCK=${JOBS_LOCK:-$APP/jobs.lock}   # each protected job holds it shared while it runs

[ -f "$FLAG" ] || { echo "no restart needed"; exit 0; }
# Hold the lock exclusively from here until the reboot itself (exec keeps it open): a job that
# starts now waits for it instead of being cut off half way.
exec 9<"$LOCK" || { echo "no $LOCK: not rebooting this week"; exit 0; }
flock -n -x 9 || { echo "a job holds $LOCK: not rebooting this week"; exit 0; }
for unit in lob-upload lob-features lob-features-old lob-features-rebuild; do
  # an installed unit that doesn't take the lock (set up before it existed) could start under
  # the reboot: run oracle_setup.sh and features/setup.sh again first
  if def=$("$SYSTEMCTL" cat "$unit.service" 2>/dev/null) && ! grep -q "^ExecStart=/usr/bin/flock -s " <<<"$def"; then
    echo "$unit doesn't take $LOCK yet (set up again to fix): not rebooting this week"; exit 0
  fi
  # only an answer that says it is not running counts; systemd says "inactive" for a unit that
  # isn't installed, so a machine without the features jobs still works
  state=$("$SYSTEMCTL" show -p ActiveState --value "$unit.service" 2>/dev/null) || state="(no answer)"
  case "$state" in
    inactive|failed) ;;
    *) echo "$unit is ${state:-(no answer)}: not rebooting this week"; exit 0;;
  esac
done
why=$(sort -u "$FLAG.pkgs" 2>/dev/null | tr '\n' ' ')
why=${why:-updates}
echo "rebooting for: $why"
# a word to the phone first; never a reason not to reboot
(cd "$APP" 2>/dev/null && "$APP/venv/bin/python" -c 'import sys, notify; notify.send("Oracle rebooting for updates", sys.argv[1])' \
   "Restart needed for: $why. The recorder starts again by itself; the gap is recorded.") || true
exec "$SYSTEMCTL" reboot
