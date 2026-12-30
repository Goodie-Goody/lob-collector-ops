"""Cheap checks on everything that is published or run by hand."""
import json
import re
import subprocess
import sys

import pytest
from conftest import OPS

TEXT = [p for p in subprocess.run(["git", "ls-files"], cwd=OPS, capture_output=True, text=True, check=True)
        .stdout.split() if not p.endswith((".parquet", ".png"))]


@pytest.mark.parametrize("script", [p for p in TEXT if p.endswith(".sh")])
def test_shell_scripts_parse(script):
    subprocess.run(["bash", "-n", str(OPS / script)], check=True)


@pytest.mark.parametrize("script", [p for p in TEXT if p.endswith(".py")])
def test_python_files_compile(script):
    compile((OPS / script).read_text(encoding="utf-8"), script, "exec")


def test_no_secret_is_committed():
    secret = re.compile(r"hf_[A-Za-z0-9]{30,}|gh[pousr]_[A-Za-z0-9]{30,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY")
    assert [p for p in TEXT if secret.search((OPS / p).read_text(encoding="utf-8", errors="ignore"))] == []


def test_cards_can_be_published():
    sys.path.insert(0, str(OPS / "tools"))
    from update_card import PUBLISH
    for _, _, files in PUBLISH:
        card = (OPS / files["README.md"]).read_text(encoding="utf-8")
        assert card.startswith("---\n") and "license: cc-by-nc-sa-4.0" in card and "**Takedown:**" in card


def test_every_day_of_trades_and_liquidations_is_in_one_viewer_subset():
    from datetime import date, timedelta
    from fnmatch import fnmatch
    card = (OPS / "dataset/CARD.md").read_text(encoding="utf-8")
    for table, first in (("trades", date(2026, 12, 15)), ("liquidations", date(2026, 12, 12))):
        new, old = (re.search(rf"config_name: {name}\n    data_files:\n((?:      - .*\n)+)", card).group(1)
                    for name in (table, f"{table}_before_{first:%Y_%m_%d}"))
        for k in range(1000):
            day = date(2026, 8, 20) + timedelta(days=k)
            hit = [any(fnmatch(f"v2/{table}/x/{day}.parquet", p.replace("**", "*")) for p in re.findall(r'"(.*)"', s))
                   for s in (new, old)]
            assert hit == [day >= first, day < first], (table, day)


def test_features_card_names_every_column():
    schema = json.loads((OPS / "features/schema.json").read_text())
    card = (OPS / "features/CARD.md").read_text(encoding="utf-8")
    assert "license: cc-by-nc-sa-4.0" in card
    patterns = []
    for name in re.findall(r"`([A-Za-z_0-9{},]+)`", card):
        rx = re.escape(name).replace(r"\{w\}", "(60|300|900)").replace(r"\{k\}", "(1|2|5|10|25)").replace(r"\{n\}", "(10|100|500)")
        patterns.append(re.compile(re.sub(r"\\\{(.*?)\\\}", lambda m: "(" + m.group(1).replace(",", "|") + ")", rx)))
    columns = {c for kind in ("spot", "perpetuals") for c, _ in schema[kind]} - {"time", "asset", "venue", "symbol"}
    assert sorted(c for c in columns if not any(p.fullmatch(c) for p in patterns)) == []


def test_kraken_files_are_in_the_checksum_lists():
    src = (OPS / "tools/backfill_manifests.py").read_text(encoding="utf-8")
    rx = re.compile(re.search(r'DAYFILE = re.compile\(r"(.*)"\)', src).group(1))
    assert rx.match("v2/depth/kraken/BTC/USD/2026-10-01.parquet") and rx.match("v2/depth/okx/BTC-USDT/2026-10-01.parquet")
    assert not rx.match("v2/manifests/2026-10-01.csv")


@pytest.mark.parametrize("args,why", [(["2026-02-31"], "not a real date"),
                                      (["2026-12-22", "2026-12-23"], "must be before"),
                                      (["22-12-2026"], "needs the first day")])
def test_rebuild_dates_are_checked_before_anything_is_installed(tmp_path, args, why):
    r = subprocess.run(["bash", str(OPS / "features" / "setup.sh"), "--rebuild-on", *args],
                       env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"}, capture_output=True, text=True)
    assert r.returncode != 0 and why in r.stdout + r.stderr
    assert list(tmp_path.iterdir()) == []                              # nothing made


FAKE_SYSTEMCTL = r"""#!/bin/sh
echo "$*" >> "$FAKE_LOG"
[ "$1" = reboot ] && exit 0
[ "$1" = show ] || exit 1
prop=$3; unit=${5%.service}
has() { case " $1 " in *" $unit "*) return 0;; esac; return 1; }
has "$FAKE_BROKEN" && exit 1
case "$prop" in
  LoadState) has "$FAKE_ABSENT" && echo not-found || echo loaded;;
  NeedDaemonReload) has "$FAKE_STALE" && echo yes || echo no;;
  ExecStart) has "$FAKE_ABSENT" && exit 0
             has "$FAKE_UNLOCKED" && echo "{ path=/x/venv/bin/python ; argv[]=/x/venv/bin/python /x/job.py ; }" \
               || echo "{ path=/usr/bin/flock ; argv[]=/usr/bin/flock -s /x/jobs.lock /x/venv/bin/python /x/job.py ; }";;
  ActiveState) has "$FAKE_BUSY" && echo activating || echo inactive;;
esac
"""


def _reboot(tmp_path, needed=True, busy="", broken="", hold=False, unlocked="", stale="", absent="", **extra):
    """reboot_if_needed.sh against a fake systemctl; returns (reboot asked for, output)."""
    import fcntl
    flag = tmp_path / "reboot-required"
    if needed:
        flag.write_text("*** System restart required ***\n")
        (tmp_path / "reboot-required.pkgs").write_text("linux-image-7.0.0-1020-oracle\ndbus\ndbus\n")
    lock = tmp_path / "jobs.lock"
    lock.touch()
    log = tmp_path / "calls"
    fake = tmp_path / "systemctl"
    fake.write_text(FAKE_SYSTEMCTL)
    fake.chmod(0o755)
    held = open(lock)
    if hold:                                                          # a job running: it holds the shared lock
        fcntl.flock(held, fcntl.LOCK_SH)
    try:
        r = subprocess.run(["bash", str(OPS / "collector" / "reboot_if_needed.sh")], capture_output=True, text=True,
                           env={"REBOOT_FLAG": str(flag), "SYSTEMCTL": str(fake), "APP": str(tmp_path / "app"),
                                "JOBS_LOCK": str(lock), "PATH": "/usr/bin:/bin", "FAKE_LOG": str(log),
                                "FAKE_BUSY": busy, "FAKE_BROKEN": broken, "FAKE_UNLOCKED": unlocked,
                                "FAKE_STALE": stale, "FAKE_ABSENT": absent, "HOLD_SECS": "0", **extra}, timeout=30)
    finally:
        held.close()
    calls = log.read_text().splitlines() if log.exists() else []
    # after asking for a reboot it waits to be stopped by it; here none comes, so it says so and fails
    assert r.returncode == (1 if "reboot" in calls else 0), r.stdout + r.stderr
    return "reboot" in calls, r.stdout


@pytest.mark.parametrize("needed,busy,reboots", [(False, "", False), (True, "lob-upload", False),
                                                 (True, "lob-features-rebuild", False), (True, "", True)])
def test_reboots_only_when_needed_and_no_job_is_running(tmp_path, needed, busy, reboots):
    asked, out = _reboot(tmp_path, needed, busy)
    assert asked is reboots, out
    if reboots:
        assert "linux-image" in out


def test_a_state_that_cannot_be_read_is_not_taken_for_idle(tmp_path):
    asked, out = _reboot(tmp_path, broken="lob-features-old")
    assert not asked and "lob-features-old" in out


def test_a_job_holding_the_lock_stops_the_reboot(tmp_path):
    """A job that started after the state checks holds the shared lock: no reboot under it."""
    asked, out = _reboot(tmp_path, hold=True)
    assert not asked, out


def test_every_protected_job_takes_the_shared_lock():
    units = (OPS / "oracle_setup.sh").read_text() + (OPS / "features" / "setup.sh").read_text()
    for script in ("upload_daily.py", "features_daily.py", "old_days.py\n", "old_days.py --rebuild"):
        line = next(x for x in units.splitlines() if x.startswith("ExecStart=") and script.strip() in x
                    and (script != "old_days.py\n" or x.endswith("old_days.py")))
        assert line.startswith("ExecStart=/usr/bin/flock -s "), line


def test_the_reboot_timer_runs_after_the_nightly_jobs_and_never_catches_up_at_boot():
    setup = (OPS / "oracle_setup.sh").read_text()
    timer = setup[setup.index("lob-reboot.timer >/dev/null"):]
    assert re.search(r"^\s*main\) REBOOT_DAY=Sun ;;", setup, re.M)               # the main recorder: Sundays
    at = re.search(r"OnCalendar=\$REBOOT_DAY \*-\*-\* (\d\d):(\d\d):00 UTC", timer)  # weekly: at most one gap a week
    assert at and (3, 0) <= (int(at.group(1)), int(at.group(2))) < (12, 0)   # after upload 00:30 and features 01:15
    assert "Persistent=false" in timer[:400]                              # a missed morning is not made up at boot
    assert "reboot_if_needed.sh" in setup and "enable -q --now lob-reboot.timer" in setup


def test_an_existing_rebuild_unit_is_moved_under_the_lock_with_its_dates_and_not_started(tmp_path):
    """An update without --rebuild-on rewrites a rebuild unit made before the lock, so a reboot
    can't run under it, and leaves it as it was otherwise: same dates, not started."""
    units, home, bin_ = tmp_path / "units", tmp_path / "home", tmp_path / "bin"
    for d in (units, home / "features" / "venv" / "bin", home / "collector", bin_):
        d.mkdir(parents=True)
    (units / "lob-features-rebuild.service").write_text(
        "[Service]\nExecStart=/x/venv/bin/python /x/old_days.py --rebuild --until 2026-12-24 --since 2026-12-07\n")
    log = tmp_path / "calls"
    for name, body in (("systemctl", f'echo "systemctl $*" >> {log}\ncase "$*" in show*) echo inactive;; esac\n'),
                       ("sudo", f'echo "sudo $*" >> {log}\nexec "$@"\n')):
        (bin_ / name).write_text("#!/bin/sh\n" + body)
        (bin_ / name).chmod(0o755)
    pip = home / "features" / "venv" / "bin" / "pip"
    pip.write_text("#!/bin/sh\nexit 0\n")                               # nothing is installed for real
    pip.chmod(0o755)
    r = subprocess.run(["bash", str(OPS / "features" / "setup.sh")], capture_output=True, text=True,
                       env={"HOME": str(home), "UNIT_DIR": str(units), "PATH": f"{bin_}:/usr/bin:/bin"})
    assert r.returncode == 0, r.stdout + r.stderr
    unit = (units / "lob-features-rebuild.service").read_text()
    start = next(x for x in unit.splitlines() if x.startswith("ExecStart="))
    assert start.startswith("ExecStart=/usr/bin/flock -s ") and start.endswith("--until 2026-12-24 --since 2026-12-07")
    assert not any("lob-features-rebuild" in c and ("enable" in c or "start" in c) for c in log.read_text().splitlines())


def test_the_reboot_refuses_while_a_job_unit_does_not_take_the_lock(tmp_path):
    """A machine never set up again since the lock came: its old units would run unlocked."""
    asked, out = _reboot(tmp_path, unlocked="lob-features-old")
    assert not asked and "lob-features-old" in out


def test_the_reboot_goes_by_what_systemd_loaded_not_the_file_on_disk(tmp_path):
    """A unit written but not yet reloaded (setup stopped half way) still runs the old command."""
    asked, out = _reboot(tmp_path, stale="lob-features-rebuild")
    assert not asked and "lob-features-rebuild" in out


def test_job_units_that_are_not_installed_do_not_stop_the_reboot(tmp_path):
    asked, out = _reboot(tmp_path, absent="lob-features lob-features-old lob-features-rebuild")
    assert asked, out


def test_both_setups_hold_the_lock_while_they_change_units():
    """From the first install or copy on, so a reboot can't cut a pip install or a copy short."""
    for script in (OPS / "oracle_setup.sh", OPS / "features" / "setup.sh"):
        text = script.read_text()
        take = text.index("flock -s 8")
        assert take < text.index("tee $UNIT_DIR/" if "UNIT_DIR" in text else "/etc/systemd/system/"), script.name
        assert take < text.index("/bin/pip\" install"), script.name
        assert take < text.index("\ncp "), script.name


def test_a_notification_that_never_returns_does_not_stop_the_reboot(tmp_path):
    py = tmp_path / "app" / "venv" / "bin" / "python"
    py.parent.mkdir(parents=True)
    py.write_text("#!/bin/sh\nsleep 60\n")                              # stuck on DNS, say
    py.chmod(0o755)
    assert _reboot(tmp_path, NOTIFY_SECS="1")[0]


def test_the_reboot_keeps_the_lock_until_shutdown_stops_it(tmp_path):
    """systemctl reboot only queues the reboot: a job waiting for the lock must not get it then.
    The unit is stopped after the jobs at shutdown, and gives the lock back if no reboot comes."""
    import fcntl
    import time
    flag, lock, log = tmp_path / "reboot-required", tmp_path / "jobs.lock", tmp_path / "calls"
    flag.write_text("*** System restart required ***\n")
    lock.touch()
    fake = tmp_path / "systemctl"
    fake.write_text(FAKE_SYSTEMCTL)
    fake.chmod(0o755)
    p = subprocess.Popen(["bash", str(OPS / "collector" / "reboot_if_needed.sh")], stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, text=True,
                         env={"REBOOT_FLAG": str(flag), "SYSTEMCTL": str(fake), "APP": str(tmp_path / "app"),
                              "JOBS_LOCK": str(lock), "PATH": "/usr/bin:/bin", "FAKE_LOG": str(log),
                              "FAKE_BUSY": "", "FAKE_BROKEN": "", "FAKE_UNLOCKED": "", "FAKE_STALE": "",
                              "FAKE_ABSENT": "", "HOLD_SECS": "4"})
    try:
        for _ in range(100):
            if log.exists() and "reboot" in log.read_text().splitlines():
                break
            time.sleep(0.05)
        time.sleep(0.3)
        with open(lock) as f:
            with pytest.raises(BlockingIOError):
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)            # a job would wait here
        out, _ = p.communicate(timeout=20)
    finally:
        p.kill()
    assert p.returncode != 0 and "no reboot" in out, out                # and then the lock is free again
    with open(lock) as f:
        fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
    unit = (OPS / "oracle_setup.sh").read_text().split("lob-reboot.service >/dev/null <<UNIT", 1)[1].split("UNIT\n", 1)[0]
    before = next(x for x in unit.splitlines() if x.startswith("Before="))
    for job in ("lob-upload", "lob-features", "lob-features-old", "lob-features-rebuild"):
        assert f"{job}.service" in before.removeprefix("Before=").split(), job


def test_a_setup_cut_short_while_writing_the_rebuild_unit_keeps_its_dates(tmp_path):
    units, home, bin_ = tmp_path / "units", tmp_path / "home", tmp_path / "bin"
    for d in (units, home / "features" / "venv" / "bin", home / "collector", bin_):
        d.mkdir(parents=True)
    dates = "--rebuild --until 2026-12-24 --since 2026-12-07"
    (units / "lob-features-rebuild.service").write_text(f"[Service]\nExecStart=/x/venv/bin/python /x/old_days.py {dates}\n")
    for name, body in (("systemctl", 'case "$*" in show*) echo inactive;; esac\n'), ("sudo", 'exec "$@"\n'),
                       ("tee", 'case "$1" in *lob-features-rebuild*) head -c 40 > "$1"; exit 1;; esac\n'
                               'exec /usr/bin/tee "$@"\n')):        # the write stops part way
        (bin_ / name).write_text("#!/bin/sh\n" + body)
        (bin_ / name).chmod(0o755)
    pip = home / "features" / "venv" / "bin" / "pip"
    pip.write_text("#!/bin/sh\nexit 0\n")
    pip.chmod(0o755)
    r = subprocess.run(["bash", str(OPS / "features" / "setup.sh")], capture_output=True, text=True,
                       env={"HOME": str(home), "UNIT_DIR": str(units), "PATH": f"{bin_}:/usr/bin:/bin"})
    assert r.returncode != 0
    assert (units / "lob-features-rebuild.service").read_text().rstrip().endswith(dates)


def test_the_features_viewer_opens_on_one_full_day():
    """The viewer shows the default subset's first rows: all of spot starts with the first day
    recorded, before any book, a page of empty cells. Open on one good day instead."""
    card = (OPS / "features" / "CARD.md").read_text()
    head = card.split("---")[1]
    default = re.search(r"- config_name: (\w+)\n    data_files: \"([^\"]+)\"\n    default: true", head)
    assert default and default.group(1) == "preview"
    assert re.fullmatch(r"spot/[a-z_]+/[A-Z]+/\d{4}-\d{2}-\d{2}\.parquet", default.group(2))
    for name in ("spot", "perpetuals", "quality"):
        assert f"config_name: {name}" in head


def _setup_with_stubs(tmp_path, busy, timer="inactive", args=(), state="active"):
    """setup.sh against stand-ins: systemctl answers as told, sudo runs only systemctl, and
    anything that would install (a venv, pip, a write under /etc) fails at once, offline."""
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    log = tmp_path / "calls"

    def stub(name, body):
        (bin_ / name).write_text("#!/bin/sh\n" + body)
        (bin_ / name).chmod(0o755)
    stub("systemctl", f'echo "systemctl $*" >> {log}\ncase "$*" in '
                      f'"is-active lob-features.timer") echo {timer};; *{busy or "nothing-busy"}*) echo {state};; '
                      f'show*) echo inactive;; esac\n')
    stub("sudo", f'case "$1" in systemctl) shift; exec {bin_}/systemctl "$@" ;; esac\n'
                 f'shift; echo "sudo $*" >> {log}; exit 98\n')
    py = sys.executable
    stub("python3", f'[ "$1" = - ] && exec {py} "$@"\necho "python3 $*" >> {log}; exit 97\n')
    home = tmp_path / "home"
    home.mkdir()
    r = subprocess.run(["bash", str(OPS / "features" / "setup.sh"), *args],
                       env={"HOME": str(home), "PATH": f"{bin_}:/usr/bin:/bin"}, capture_output=True, text=True)
    return r, (log.read_text().splitlines() if log.exists() else []), home


@pytest.mark.parametrize("args", [[], ["--old-on"], ["--rebuild-on", "2026-12-23"], ["--on"]])
@pytest.mark.parametrize("busy", ["lob-features-rebuild", "lob-features-old", "lob-features.service"])
@pytest.mark.parametrize("state", ["active", "activating", "deactivating"])
def test_setup_changes_nothing_under_a_features_job_that_is_running(tmp_path, args, busy, state):
    """Not even a job waiting to restart: its package and scripts would change under it."""
    r, calls, home = _setup_with_stubs(tmp_path, busy, args=args, state=state)
    assert r.returncode != 0 and "stop it first" in r.stdout + r.stderr, r.stdout + r.stderr
    assert not any(c.startswith(("python3", "sudo")) for c in calls), calls      # nothing installed or written
    assert list(home.iterdir()) == []


def test_setup_stops_the_nightly_timer_while_it_checks_and_installs(tmp_path):
    r, calls, _ = _setup_with_stubs(tmp_path, "lob-features-rebuild", timer="active")
    assert r.returncode != 0
    stop, start = calls.index("systemctl stop lob-features.timer"), calls.index("systemctl start lob-features.timer")
    first_check = next(i for i, c in enumerate(calls) if c.startswith("systemctl show"))
    assert stop < first_check < start                                    # off before the check, back on after


def test_a_running_nightly_job_gets_a_command_that_stops_it(tmp_path):
    r, _, _ = _setup_with_stubs(tmp_path, "lob-features.service")
    assert "sudo systemctl stop lob-features.service" in r.stdout


def test_the_rebuild_unit_is_not_restarted_after_bad_dates():
    setup = (OPS / "features" / "setup.sh").read_text()
    unit = setup[setup.index("lob-features-rebuild.service.new >/dev/null <<UNIT"):]
    assert "RestartPreventExitStatus=2" in unit[:unit.index("\nUNIT")]


def test_bad_rebuild_dates_are_refused_before_the_unit_is_replaced():
    setup = (OPS / "features" / "setup.sh").read_text()
    assert setup.index("--plan >/dev/null") < setup.index("lob-features-rebuild.service.new >/dev/null <<UNIT")


def test_the_reboot_runs_as_root_only_from_a_root_owned_copy():
    """The service runs as root, so nothing it runs as root may be writable by the collector user."""
    setup = (OPS / "oracle_setup.sh").read_text()
    copy = next(x for x in setup.splitlines() if x.startswith('cp "$REPO/collector/run_collector.py"'))
    assert "reboot_if_needed.sh" not in copy                          # not into the collector's own folder
    assert 'sudo install -o root -g root -m 755 "$REPO/collector/reboot_if_needed.sh" /usr/local/sbin/lob-reboot-if-needed' in setup
    unit = setup.split("lob-reboot.service >/dev/null <<UNIT", 1)[1].split("UNIT\n", 1)[0]
    assert "ExecStart=/bin/bash /usr/local/sbin/lob-reboot-if-needed" in unit
    assert "Environment=NOTIFY_USER=" in unit and "Environment=APP=$APP" in unit


@pytest.mark.parametrize("user", ["ubuntu", ""])
def test_as_root_the_notice_is_sent_as_the_collector_user_or_not_at_all(tmp_path, user):
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    log = tmp_path / "calls"
    py = tmp_path / "app" / "venv" / "bin" / "python"
    py.parent.mkdir(parents=True)
    for f, body in ((bin_ / "id", 'echo 0\n'),
                    (bin_ / "runuser", f'echo "runuser $*" >> {log}\nshift 3\nexec "$@"\n'),
                    (py, f'echo "notice" >> {log}\n')):
        f.write_text("#!/bin/sh\n" + body)
        f.chmod(0o755)
    assert _reboot(tmp_path, PATH=f"{bin_}:/usr/bin:/bin", NOTIFY_USER=user)[0]
    calls = log.read_text().splitlines()
    if user:
        sent_as = next(i for i, c in enumerate(calls) if c.startswith(f"runuser -u ubuntu -- timeout 30 {py} -c "))
        assert sent_as < calls.index("notice")
    else:
        assert "notice" not in calls and not any(c.startswith("runuser") for c in calls)


def test_the_manual_features_build_takes_the_same_lock():
    readme = (OPS / "README.md").read_text()
    line = next(x for x in readme.splitlines() if "features_daily.py --day" in x and "--no-upload" in x)
    assert line.startswith("flock -s ~/collector/jobs.lock "), line


def test_the_reboot_notice_names_no_provider():
    """The notice title already carries the server's name (notify.py); the script runs on servers at
    more than one provider, so its own words name none."""
    script = (OPS / "collector" / "reboot_if_needed.sh").read_text()
    sent = re.search(r'notify\.send\("([^"]+)"', script)
    assert sent and sent.group(1) == "Rebooting for updates"
