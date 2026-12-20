"""Health check for all lob-collector groups. Exit 0 = healthy, 1 = problem.

Runs every 5 minutes from the lob-health timer. Checks, for every group in
series.json: status file fresh (<120 s), every series has depth <300 s and
trades <600 s old. Also: a Parquet file written in the last 10 min, disk
>10 GB free, and (once a token exists) yesterday on Hugging Face by 02:00.

Alerts (ntfy): a PROBLEM message when an exchange (or anything else) fails two
checks in a row (10 min, so a restart does not alert), also when another one is
already failing, and a RECOVERED message when everything is fine again. An
exchange silent during maintenance it announced (maintenance.py) is not a
problem until 30 minutes after the announced end. Optional
Healthchecks.io ping if ~/collector/hc_url exists.
"""
import json
import shutil
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

APP = Path(__file__).resolve().parent
STATE = APP / "alerts.json"      # not health_state.json: an older version of this file could not read it
PLANNED = "planned maintenance"


def series_key(exchange, asset):
    """One spelling per series, whatever form the record carries
    (BTC-USDT, BTC/USD, BTC-USDT-SWAP, XBT/USD -> BTCUSDT, BTCUSD, BTCUSDT, BTCUSD)."""
    a = "".join(ch for ch in str(asset).upper() if ch.isalnum())
    for suffix in ("SWAP", "PERP"):
        if a.endswith(suffix) and len(a) > len(suffix) + 3:
            a = a[: -len(suffix)]
    for old, new in (("XBT", "BTC"), ("XDG", "DOGE")):
        if a.startswith(old):
            a = new + a[len(old):]
    return f"{exchange}:{a}"


def source(problem):
    """What a problem is about: an exchange, a [group], or 'disk low', 'upload'..."""
    return problem.split("]")[0] + "]" if problem.startswith("[") else problem.split(":")[0]


def run():
    """Return (ok, summary line, list of problems)."""
    return check()[:3]


def check():
    """The same, and the exchanges that are silent as planned."""
    config = json.loads((APP / "series.json").read_text())
    now = time.time()
    problems = []
    oldest_start = now

    for group, specs in config["groups"].items():
        expected = [series_key(s["exchange"], a) for s in specs for a in s["assets"]]
        try:
            st = json.loads((APP / f"status-{group}.json").read_text())
        except Exception as e:
            problems.append(f"[{group}] status file unreadable ({e.__class__.__name__}): not running?")
            continue
        oldest_start = min(oldest_start, st["started"])
        age = now - st["written"]
        if age > 120:
            problems.append(f"[{group}] status is {age:.0f}s old: process frozen")
        grace = now - st["started"] < 180
        for k in expected:
            seen = st["last_seen"].get(k, {})
            for kind, limit in (("depth", 300), ("trade", 600)):
                t = seen.get(kind)
                if t is None:
                    if not grace:
                        problems.append(f"{k} {kind}: no data since start")
                elif now - t > limit:
                    problems.append(f"{k} {kind}: silent {now - t:.0f}s")

    files = list((APP / "data").rglob("*.parquet"))
    # market data only: a new maintenance notice does not show that prices reach the disk
    recent = [p for p in files if now - p.stat().st_mtime < 600 and "maintenance" not in p.relative_to(APP / "data").parts[:1]]
    if now - oldest_start > 600 and not recent:
        problems.append("no Parquet file written in the last 10 min")

    free_gb = shutil.disk_usage("/").free / 1e9
    if free_gb < 10:
        problems.append(f"disk low: {free_gb:.1f} GB free")

    if (APP / "hf_token").exists():
        utc = datetime.now(timezone.utc)
        yday = (utc.date() - timedelta(days=1)).isoformat()
        try:
            uploaded = json.loads((APP / "upload_state.json").read_text())["uploaded"]
        except Exception:
            uploaded = {}
        if utc.hour >= 2 and yday >= "2026-12-12" and yday not in uploaded:
            problems.append(f"upload: {yday} not on Hugging Face yet (journalctl -u lob-upload)")

    quiet = {}
    try:
        import maintenance
        until = maintenance.planned(now)
        quiet = {source(p): until[source(p)] for p in problems if source(p) in until}
        problems = [p for p in problems if source(p) not in quiet]
    except Exception as e:      # never let this hide a real problem
        problems.append(f"maintenance: list unreadable ({e.__class__.__name__}: {e})")

    ok = not problems
    summary = ("healthy" if ok else "PROBLEM") + \
        f" | groups={len(config['groups'])} files={len(files)} recent10m={len(recent)} disk_free={free_gb:.0f}GB" + \
        "".join(f" | {PLANNED}: {ex} silent, alerts back at {datetime.fromtimestamp(t, timezone.utc):%H:%M} UTC"
                for ex, t in sorted(quiet.items()))
    return ok, summary, problems, set(quiet)


def alert(ok, summary, problems, quiet=()):
    """Send a message when something has failed twice in a row, and one when all of it is fine again.

    fails    how many checks in a row each source has failed
    alerted  sources failing now that a message was sent for
    owed     every source a message was sent for since the last all-clear
    """
    try:
        st = json.loads(STATE.read_text())
        fails, alerted, owed = dict(st["fails"]), set(st["alerted"]), set(st["owed"])
    except Exception:           # first run
        fails, alerted, owed = {}, set(), set()
    failing = {source(p) for p in problems}
    fails = {k: fails.get(k, 0) + 1 for k in failing}
    alerted &= failing          # so that it alerts again if it comes back, or outlasts its maintenance
    new = sorted(k for k in failing if fails[k] >= 2 and k not in alerted)
    if new:
        from notify import send
        body = summary + "\n\n" + "\n".join("- " + p for p in problems) + \
            "\n\nOn the VM:  ~/collector/venv/bin/python ~/collector/check_health.py" \
            "\n             journalctl -u 'lob-collector@*' --since '-30 min'"
        if send("PROBLEM: " + next(p for p in problems if source(p) == new[0]), body):
            alerted |= set(new)
            owed |= set(new)
    # Silent because of maintenance is not recovered: the all-clear waits for it.
    if ok and owed and not owed & set(quiet):
        from notify import send
        if send("RECOVERED: collector healthy again", summary):
            owed = set()
    STATE.write_text(json.dumps({"fails": fails, "alerted": sorted(alerted), "owed": sorted(owed)}))


if __name__ == "__main__":
    sys.path.insert(0, str(APP))
    ok, summary, problems, quiet = check()
    print(summary)
    for p in problems:
        print("  -", p)
    if "--no-alert" not in sys.argv:
        alert(ok, summary, problems, quiet)
    hc = APP / "hc_url"
    if hc.exists():
        url = hc.read_text().strip() + ("" if ok else "/fail")
        try:
            body = (summary + "\n" + "\n".join(problems)).encode()
            urllib.request.urlopen(urllib.request.Request(url, data=body), timeout=10)
        except Exception as e:
            print("  (healthchecks ping failed:", e, ")")
    sys.exit(0 if ok else 1)
