"""Three made-up days (14 to 16 Dec 2026) saved like the recorder saves them, and a fake
Hugging Face, so the real jobs can be run end to end without a network or a token.

The messages come from the package's own test data: PACKAGE_TESTS is the ``tests``
folder of a checkout of the package (default: ../crypto-lob-stream/tests, or the folder
name it had before the rename, ../crypto_lob_stream_pypi/tests)."""
import hashlib
import os
import shutil
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import pytest

HERE = Path(__file__).resolve().parent
OPS = HERE.parent
_CHECKOUT = next((OPS.parent / n for n in ("crypto-lob-stream", "crypto_lob_stream_pypi") if (OPS.parent / n).is_dir()),
                 OPS.parent / "crypto-lob-stream")
PACKAGE_TESTS = Path(os.environ.get("PACKAGE_TESTS", _CHECKOUT / "tests")).resolve()
sys.path.insert(0, str(PACKAGE_TESTS))
sys.path.insert(0, str(OPS / "collector"))
SERIES = ["binance.BTCUSDT", "binance_futures.BTCUSDT", "kraken.BTCUSD"]
DAYS = [date(2026, 12, d) for d in (14, 15, 16)]


def _capture(data: Path, scratch: Path):
    import test_features_all_venues as t
    for v in ("binance_futures", "kraken"):
        t._as_venue(scratch, v)
    for table in ("depth", "snapshots", "trades"):
        d = pl.read_parquet(str(t.GOLD / "capture" / table / "binance/BTCUSDT/*.parquet"))
        p = scratch / table / "binance" / "BTCUSDT" / "x.parquet"
        p.parent.mkdir(parents=True)
        (d.with_columns(pl.col("trade_id") + 1) if table == "trades" else d).write_parquet(p)
    start = int(datetime(2026, 12, 14, tzinfo=timezone.utc).timestamp() * 1000)
    for f in sorted(scratch.rglob("*.parquet")):
        d, rel = pl.read_parquet(f), f.parent.relative_to(scratch)
        parts = []
        for k in range(12):                                        # six hours of messages, twelve times over
            shift = start - t.T0 + k * 6 * 3_600_000
            ex = [(pl.col(c) + shift).alias(c) for c in ("timestamp_ms", "exchange_ts") if c in d.columns]
            step = shift if rel.parts[1] == "kraken" else 24_000 * k   # Kraken's ids are times
            ex += [(pl.col(c) + step).alias(c) for c in ("first_update_id", "last_update_id") if c in d.columns]
            if "trade_id" in d.columns:
                # the test trades wander far from the test book; the jobs would rightly withhold that
                ex += [pl.col("trade_id") + 20_000 * k, (100 + (pl.col("price") - 100) * 0.01).alias("price")]
            parts.append(d.with_columns(ex))
        _save(pl.concat(parts), data / rel)
    n = 3 * 2880
    ts = start + pl.Series(range(n)) * 30_000
    for table, cols in (("funding", {"mark_price": [100.0] * n, "funding_rate": [1e-4] * n}),
                        ("open_interest", {"open_interest": [50.0] * n, "open_interest_value": [5000.0] * n})):
        _save(pl.DataFrame({"timestamp_ms": ts, "exchange_ts": ts, **cols}), data / table / "binance_futures" / "BTCUSDT")


def _save(d, folder):
    """Ten-minute files named by the second they were written, like the recorder's."""
    folder.mkdir(parents=True, exist_ok=True)
    for (b,), x in d.with_columns((pl.col("timestamp_ms") // 600_000).alias("b")).partition_by("b", as_dict=True).items():
        at = datetime.fromtimestamp((b + 1) * 600 + 3, timezone.utc)
        x.drop("b").write_parquet(folder / f"{at:%Y-%m-%d-%H%M%S}.parquet")


def digest(folder):
    h = hashlib.sha256()
    for p in sorted(Path(folder).rglob("*.parquet")):
        h.update(str(p.relative_to(folder)).encode() + p.read_bytes())
    return h.hexdigest()


class World:
    """A pretend server: collector folder, features folder, phone and Hugging Face."""

    def __init__(self, root: Path):
        self.root, self.collector, self.features = root, root / "collector", root / "features"
        self.hub = root / "hub"
        self.raw, self.published = self.hub / "crypto-lob-stream", self.hub / "crypto-lob-stream-features"
        for p in (self.collector, self.features, self.raw, self.published):
            p.mkdir(parents=True)
        for f in ("features_daily.py", "old_days.py", "schema.json"):
            shutil.copy(OPS / "features" / f, self.features)
        shutil.copy(OPS / "collector" / "upload_daily.py", self.collector)
        (self.collector / "hf_token_features").write_text("hf_fake")
        (self.collector / "notify.py").write_text(
            "def send(s, b):\n    print('PHONE:', s, '|', b.replace(chr(10), ' / '), flush=True)\n    return True\n")
        path = [str(HERE / "fake_hub"), *filter(None, [os.environ.get("PYTHONPATH")])]
        if (PACKAGE_TESTS.parent / "crypto_lob_stream").is_dir():
            path.append(str(PACKAGE_TESTS.parent))
        self.env = {**os.environ, "COLLECTOR_DIR": str(self.collector), "FEATURES_DIR": str(self.features),
                    "FAKE_HUB": str(self.hub), "PYTHONPATH": os.pathsep.join(path), "PYTHONUNBUFFERED": "1"}

    def command(self, script, *args):
        return [sys.executable, str(HERE / "run_at.py"), str(self.features / script), *args]

    def run(self, script, *args):
        return subprocess.run(self.command(script, *args), env=self.env, cwd=self.features,
                              capture_output=True, text=True, timeout=1200)

    def start(self, script, *args):
        return subprocess.Popen(self.command(script, *args), env=self.env, cwd=self.features,
                                stdout=subprocess.PIPE, text=True, start_new_session=True)

    def file(self, sid, day):
        venue, sym = sid.split(".")
        return self.published / ("perpetuals" if venue == "binance_futures" else "spot") / venue / sym / f"{day}.parquet"


@pytest.fixture(scope="session")
def world(tmp_path_factory):
    import upload_daily
    w = World(tmp_path_factory.mktemp("server"))
    _capture(w.collector / "data", w.root / "scratch")
    upload_daily.DATA = w.collector / "data"
    for d in DAYS:                                                 # the raw dataset, as our own uploader makes it
        upload_daily.build_day(d, w.raw / "v2")
    # a day with snapshots only, as in late August
    snaps = w.raw / "v2/snapshots/binance/BTCUSDT"
    shutil.copy(next(snaps.glob("*.parquet")), snaps / "2026-12-10.parquet")
    w.before = digest(w.collector / "data")
    return w

