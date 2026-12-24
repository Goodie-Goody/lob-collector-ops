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
  ask() { "$SYSTEMCTL" show -p "$1" --value "$unit.service" 2>/dev/null; }
  # A unit that isn't installed (the features jobs are optional) is no reason to wait.
  load=$(ask LoadState) || { echo "$unit: no answer from systemd: not rebooting this week"; exit 0; }
  [ "$load" = not-found ] && continue
  # Go by what systemd has loaded, not the file on disk: a unit written but not yet reloaded
  # (a setup stopped half way) still runs its old command.
  [ "$(ask NeedDaemonReload)" = no ] || { echo "$unit changed on disk but isn't reloaded: not rebooting this week"; exit 0; }
  # ...and a loaded unit that doesn't take the lock (set up before it existed) could start under
  # the reboot: run oracle_setup.sh and features/setup.sh again first
  case "$(ask ExecStart)" in
    *"argv[]=/usr/bin/flock -s "*) ;;
    *) echo "$unit doesn't take $LOCK yet (set up again to fix): not rebooting this week"; exit 0;;
  esac
  # only an answer that says it is not running counts
  state=$(ask ActiveState) || state="(no answer)"
  case "$state" in
    inactive|failed) ;;
    *) echo "$unit is ${state:-(no answer)}: not rebooting this week"; exit 0;;
  esac
done
why=$(sort -u "$FLAG.pkgs" 2>/dev/null | tr '\n' ' ')
why=${why:-updates}
echo "rebooting for: $why"
# a word to the phone first; never a reason not to reboot, even if it never returns. Run as
# root (the service), the collector's own code only ever runs as the collector user.
as=""
if [ "$(id -u)" = 0 ]; then as=${NOTIFY_USER:+runuser -u $NOTIFY_USER --}; fi
if [ "$(id -u)" = 0 ] && [ -z "$as" ]; then echo "no NOTIFY_USER: no notice"; else
(cd "$APP" 2>/dev/null && $as timeout "${NOTIFY_SECS:-30}" "$APP/venv/bin/python" -c 'import sys, notify; notify.send("Oracle rebooting for updates", sys.argv[1])' \
   "Restart needed for: $why. The recorder starts again by itself; the gap is recorded.") || true
fi
# systemctl only queues the reboot. The lock stays held until shutdown stops this unit, which
# lob-reboot.service orders after the jobs, so a job waiting for the lock never starts on the
# way down. If no reboot has come within HOLD_SECS, give the lock back and say so.
"$SYSTEMCTL" reboot || { echo "systemctl reboot failed: no reboot"; exit 1; }
sleep "${HOLD_SECS:-600}"
echo "no reboot within ${HOLD_SECS:-600}s of asking for one: giving the lock back"
exit 1
