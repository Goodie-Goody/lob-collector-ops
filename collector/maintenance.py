"""Maintenance the exchanges announced: which exchange may be silent, and when.

Two sources: the `maintenance` table (Kraken and OKX, read by the recorder every 15
minutes) and maintenance.json, filled in by hand for the others (times in UTC).
What was announced is kept in maintenance_state.json, because the raw files are
deleted after a few days and a notice can be a week old when the work starts.
"""
import fcntl
import json
import time
from datetime import datetime, timezone
from pathlib import Path

APP = Path(__file__).resolve().parent
GRACE_S = 30 * 60               # after the announced end, before alerts come back
LONGEST_S = 12 * 3600           # a notice never keeps alerts quiet for longer than this
KEEP_S = 30 * 86400            # so a report that is days late can still name it
NO_END_S = 2 * 3600             # assumed length when no end is given
# Work that does not stop prices: no reason to expect silence.
HARMLESS = {"block trading", "trading bot", "spread trading", "copy trading", "trading (some accounts)", "spot_rest"}


def harmless(service):
    """Kraken futures and FIX are separate systems: we record Kraken spot over websocket."""
    return service in HARMLESS or service.startswith("futures_") or service.endswith("_fix")


def _ms(text):
    return int(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc).timestamp() * 1000)


def _recorded():
    """The latest row of every notice still in the recorder's files, of the last 30 days, or of a day
    the nightly report has not covered yet, so a late report still finds it.
    The health check and the nightly upload both call this, so one waits for the other."""
    import pyarrow.parquet as pq
    path, now = APP / "maintenance_state.json", time.time()
    with open(APP / "maintenance_state.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            known = json.loads(path.read_text())
        except Exception:
            known = {}
        before, on_disk = dict(known), set()
        for p in sorted((APP / "data" / "maintenance").rglob("*.parquet")):
            try:
                rows = pq.read_table(p).to_pylist()
            except Exception:       # unreadable: the others still count
                continue
            for r in rows:
                k = f"{r['exchange']}|{r['notice_id']}"
                on_disk.add(k)
                if r["timestamp_ms"] >= known.get(k, r)["timestamp_ms"]:
                    known[k] = r
        reported = _reported_days()
        known = {k: r for k, r in known.items()
                 if k in on_disk or _end_ms(r) / 1000 > now - KEEP_S or not _days(r) <= reported}
        if known != before:
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(known))
            tmp.replace(path)
    return list(known.values())


def _end_ms(r):
    """When a notice's silence is assumed to end, as windows() reads it (end, or start + NO_END_S, capped)."""
    end = r["end_ms"] or r["start_ms"] + NO_END_S * 1000
    return min(end, r["start_ms"] + LONGEST_S * 1000)


def _reported_days():
    """Days the nightly report has covered. Unreadable: none, so nothing is forgotten."""
    try:
        return set(json.loads((APP / "upload_state.json").read_text())["uploaded"])
    except Exception:
        return set()


def _days(r):
    """The UTC days a notice touches, as 'YYYY-MM-DD'."""
    first = int(r["start_ms"] // 86_400_000)
    last = int(_end_ms(r) // 86_400_000)
    return {datetime.fromtimestamp(d * 86400, timezone.utc).date().isoformat() for d in range(first, last + 1)}


def windows():
    """[(exchange, start, end, title)] in seconds, for work that can stop the data."""
    out = []
    for m in json.loads((APP / "maintenance.json").read_text()):
        out += [(ex, _ms(m["start"]) / 1000, _ms(m["end"]) / 1000, m["title"]) for ex in m["exchanges"]]
    for r in _recorded():
        affects = {a.strip() for a in (r["affects"] or "").split(",")} - {""}
        if affects and all(harmless(a) for a in affects):
            continue
        start, end = r["start_ms"], r["end_ms"] or r["start_ms"] + NO_END_S * 1000
        if r["state"] == "removed":
            if r["timestamp_ms"] < start:
                continue                                    # called off or moved
            if r["exchange"].startswith("okx"):
                end = min(end, r["timestamp_ms"])           # OKX lists work until it is over; Kraken only until it starts
        out.append((r["exchange"], start / 1000, min(end / 1000, start / 1000 + LONGEST_S), r["title"]))
    return out


def planned(now=None):
    """{exchange: when alerts come back} for exchanges with announced work now."""
    now, out = now or time.time(), {}
    for ex, start, end, _ in windows():
        if start <= now < end + GRACE_S:
            out[ex] = max(out.get(ex, 0), end + GRACE_S)
    return out


def on_day(exchange, lo, hi):
    """'15:00-19:00' for each announced window of this exchange between lo and hi (seconds)."""
    f = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime("%H:%M")  # noqa: E731
    return ", ".join(sorted({f"{f(a)}-{f(b)}" for ex, a, b, _ in windows() if ex == exchange and a < hi and b > lo}))
