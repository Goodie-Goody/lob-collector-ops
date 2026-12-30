#!/usr/bin/env python3
"""Download CryptoHFTData's files for the second-recording comparison (docs/SECOND_RECORDING.md).

Run on Goody's laptop only: the files are not ours to publish, and nothing here uploads anything.
The key is read from the environment variable CRYPTOHFTDATA_API_KEY, never from a file or an argument.

    compare/cryptohftdata.py --out ~/second-recording/cryptohftdata [--start 2026-12-18 --end 2026-12-26]

Files are one symbol and one UTC hour each, at

    https://api.cryptohftdata.com/download?file={exchange}/{YYYY-MM-DD}/{HH}/{SYMBOL}_{kind}.parquet

and are saved unchanged under {out}/{exchange}/{kind}/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet. Before any
download, the symbols each exchange has for each kind are asked for (/v1/symbols), so a symbol or a
kind that doesn't exist stops the run at once instead of turning into hundreds of missing hours.
Re-running skips what is on disk. Hours the server doesn't have are listed in {out}/missing.csv.
"""
import argparse
import csv
import io
import json
import os
import sys
import time
from datetime import date, timedelta
from pathlib import Path

BASE = "https://api.cryptohftdata.com"
ENV_KEY = "CRYPTOHFTDATA_API_KEY"
PARQUET, ZSTD = b"PAR1", b"\x28\xb5\x2f\xfd"

# our series -> (their exchange id, the kinds compared). From their exchange list: Bybit's
# futures id is "bybit", with no suffix.
VENUES = {
    "binance_futures": ("binance_futures", ("orderbook", "trades", "mark_price", "open_interest", "liquidations")),
    "bybit_linear": ("bybit", ("orderbook", "trades", "mark_price", "open_interest", "liquidations")),
    "kraken": ("kraken_spot", ("orderbook", "trades")),
}
ASSETS = ("BTC", "ETH", "SOL")
QUOTE = {"binance_futures": "USDT", "bybit_linear": "USDT", "kraken": "USD"}
WINDOW = (date(2026, 12, 18), date(2026, 12, 26))      # 18 Dec 00:00 to 27 Dec 00:00


def plain(symbol: str) -> str:
    """'BTC/USD', 'XBT-USD', 'btcusd' -> 'BTCUSD', to match a symbol however the venue writes it."""
    s = "".join(ch for ch in symbol.upper() if ch.isalnum())
    return "BTC" + s[3:] if s.startswith("XBT") else s


def pick_symbol(listed, base: str, quote: str):
    """The one listed symbol for base/quote, or None. More than one is an error: ask, don't guess."""
    found = [s for s in listed if plain(s) == base + quote]
    if len(found) > 1:
        raise SystemExit(f"more than one symbol for {base}{quote}: {found}")
    return found[0] if found else None


def unwrap(payload: bytes) -> bytes:
    """A whole Parquet file, from the bytes as sent (plain or zstd-wrapped)."""
    if payload[:4] == ZSTD:
        import zstandard
        payload = zstandard.ZstdDecompressor().stream_reader(io.BytesIO(payload)).read()
    if payload[:4] != PARQUET or payload[-4:] != PARQUET:
        raise ValueError(f"not a complete Parquet file (starts {payload[:8]!r})")
    return payload


class Client:
    def __init__(self, key: str, session=None, retries: int = 5):
        import requests
        self.key, self.session, self.retries = key, session or requests.Session(), retries

    def _get(self, url, params):
        delay = 2.0
        for attempt in range(self.retries):
            try:
                r = self.session.get(url, params={**params, "api_key": self.key}, timeout=120)
            except Exception as e:               # network trouble: wait and try again
                print(f"  network error ({e.__class__.__name__}), retry {attempt + 1}", file=sys.stderr)
            else:
                if r.status_code == 404:
                    return None
                if r.status_code in (401, 403):
                    # a refused key won't start working: stop now, and never print the key
                    raise SystemExit(f"CryptoHFTData refused the key (HTTP {r.status_code}). Check {ENV_KEY}: "
                                     "it should be the whole key from your account page, with no spaces.")
                if r.status_code == 200:
                    return r.content
                print(f"  HTTP {r.status_code}, retry {attempt + 1}", file=sys.stderr)
            time.sleep(delay)
            delay *= 2
        raise RuntimeError(f"gave up on {params} after {self.retries} tries")

    def symbols(self, exchange: str, kind: str) -> list[str]:
        body = self._get(f"{BASE}/v1/symbols", {"exchange": exchange, "data_type": kind})
        if body is None:
            return []
        data = json.loads(body)
        items = data.get("symbols", data.get("data", [])) if isinstance(data, dict) else data
        # a plain list of names, or a list of records with the name in "symbol"
        return [i["symbol"] if isinstance(i, dict) else str(i) for i in items]

    def file(self, exchange: str, kind: str, symbol: str, day: date, hour: int):
        return self._get(f"{BASE}/download", {"file": f"{exchange}/{day}/{hour:02d}/{symbol}_{kind}.parquet"})


def plan(client) -> list[tuple[str, str, str, str]]:
    """(our venue, their exchange, kind, their symbol) for everything compared. Stops if any is missing."""
    jobs, problems = [], []
    for venue, (exchange, kinds) in VENUES.items():
        for kind in kinds:
            listed = client.symbols(exchange, kind)
            for base in ASSETS:
                sym = pick_symbol(listed, base, QUOTE[venue])
                if sym is None:
                    problems.append(f"{exchange} has no {kind} for {base}{QUOTE[venue]}")
                else:
                    jobs.append((venue, exchange, kind, sym))
    if problems:
        raise SystemExit("before downloading anything:\n  " + "\n  ".join(problems))
    return jobs


def days(start: date, end: date):
    while start <= end:
        yield start
        start += timedelta(days=1)


def download(client, out: Path, start: date, end: date) -> dict:
    jobs = plan(client)
    (out / "symbols.json").parent.mkdir(parents=True, exist_ok=True)
    (out / "symbols.json").write_text(json.dumps([dict(zip(("venue", "exchange", "kind", "symbol"), j)) for j in jobs], indent=1))
    counts = {"saved": 0, "on_disk": 0, "missing": 0, "hours_without_liquidations": 0}
    missing = []
    for venue, exchange, kind, sym in jobs:
        for d in days(start, end):
            for h in range(24):
                path = out / exchange / kind / plain(sym) / d.isoformat() / f"{h:02d}.parquet"
                if path.exists():
                    counts["on_disk"] += 1
                    continue
                body = client.file(exchange, kind, sym, d, h)
                if body is None:
                    # liquidations only have files for hours with a liquidation: not a gap
                    if kind == "liquidations":
                        counts["hours_without_liquidations"] += 1
                    else:
                        missing.append((exchange, kind, sym, d.isoformat(), h))
                        counts["missing"] += 1        # the rows of missing.csv
                    continue
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp = path.with_suffix(".part")
                tmp.write_bytes(unwrap(body))
                tmp.replace(path)                 # a half-written file never looks finished
                counts["saved"] += 1
        print(f"{exchange} {kind} {sym}: done", flush=True)
    with open(out / "missing.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["exchange", "kind", "symbol", "day", "hour"])
        w.writerows(missing)
    return counts


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--start", type=date.fromisoformat, default=WINDOW[0])
    ap.add_argument("--end", type=date.fromisoformat, default=WINDOW[1])
    args = ap.parse_args()
    key = os.environ.get(ENV_KEY)
    if not key:
        sys.exit(f"set {ENV_KEY} in the environment first (never in a file in this repository)")
    counts = download(Client(key), args.out.expanduser(), args.start, args.end)
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
