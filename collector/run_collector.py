"""lob-collector: one crypto-lob-stream process per group in series.json.

Usage: run_collector.py GROUP

Each group runs as its own process (systemd unit lob-collector@GROUP), so
one group's Parquet flush never slows another group's feeds. All groups
write to the same data directory; paths are keyed by exchange/asset, so
they never collide as long as each exchange+asset is in only one group.

Writes status-GROUP.json every 15 s (last update per series) and pings the
systemd watchdog only while data is arriving, so a frozen process is
restarted automatically.
"""
import json
import os
import socket
import sys
import threading
import time
from pathlib import Path

from crypto_lob_stream import LOBStreamer

APP = Path(__file__).resolve().parent
GROUP = sys.argv[1]
CONFIG = json.loads((APP / "series.json").read_text())
SERIES = CONFIG["groups"][GROUP]
STATUS = APP / f"status-{GROUP}.json"

started = launched = time.time()
try:             # what was last heard before a restart, so a restart cannot hide a silent exchange
    _before = json.loads(STATUS.read_text())
    last_seen = _before["last_seen"]
    if not last_seen:                   # it never heard anything: keep counting from the first start
        started = min(started, float(_before["started"]))
except Exception:
    last_seen = {}   # "exchange:ASSET" -> {"depth": t, "trade": t}
counts = {}      # "exchange:ASSET" -> {"depth": n, "trade": n}
lock = threading.Lock()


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


def _touch(kind):
    def cb(rec):
        k = series_key(rec["exchange"], rec["asset"])
        now = time.time()
        with lock:
            last_seen.setdefault(k, {})[kind] = now
            c = counts.setdefault(k, {"depth": 0, "trade": 0})
            c[kind] += 1
    return cb


def sd_notify(msg):
    addr = os.environ.get("NOTIFY_SOCKET")
    if not addr:
        return
    if addr[0] == "@":
        addr = "\0" + addr[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
            s.connect(addr)
            s.sendall(msg.encode())
    except OSError:
        pass


def in_maintenance(now):
    """Every exchange of this group is silent as announced: restarting would not help."""
    try:
        sys.path.insert(0, str(APP))
        import maintenance
        planned = maintenance.planned(now)
        return all(s["exchange"] in planned for s in SERIES)
    except Exception:       # unreadable list: the watchdog works as before
        return False


def monitor():
    expected = [series_key(s["exchange"], a) for s in SERIES for a in s["assets"]]
    while True:
        now = time.time()
        with lock:
            snap = {k: dict(v) for k, v in last_seen.items()}
            cnt = {k: dict(v) for k, v in counts.items()}
        newest = max((t for v in snap.values() for t in v.values()), default=0)
        if now - newest < 60 or now - launched < 180 or in_maintenance(now):
            sd_notify("WATCHDOG=1")
        tmp = STATUS.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "group": GROUP, "written": now, "started": started,
            "expected": expected, "last_seen": snap, "counts": cnt,
        }))
        tmp.replace(STATUS)
        time.sleep(15)


if __name__ == "__main__":
    threading.Thread(target=monitor, daemon=True).start()
    sd_notify("READY=1")
    LOBStreamer(
        exchanges=SERIES,
        output="local",
        output_dir=str(APP / "data"),
        flush_interval=int(CONFIG.get("flush_interval", 120)),
        # every group has at least one busy coin: 20 s without any message is a fault,
        # even if the exchange still answers pings
        max_silence=20,
        checkpoint_interval=3600,        # every full book, once an hour
        maintenance_interval=900,        # what Kraken and OKX announce, every 15 minutes
        on_depth=_touch("depth"),
        on_trade=_touch("trade"),
        log_dir=str(APP / "logs" / GROUP),
    ).run()
