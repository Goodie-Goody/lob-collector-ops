"""Run a script as if it were 17 Dec 2026, 12:00 UTC, with sleeps cut short.

    python run_at.py <script.py> [arguments]
"""
import datetime as dt
import runpy
import sys
import time

import polars  # noqa: F401  (must load before the clock is changed)
import pyarrow.parquet  # noqa: F401

real_sleep, NOON = time.sleep, dt.datetime(2026, 12, 17, 12, tzinfo=dt.timezone.utc)


class Fixed(dt.datetime):
    @classmethod
    def now(cls, tz=None):
        return NOON.astimezone(tz) if tz else NOON.replace(tzinfo=None)


time.sleep = lambda s: real_sleep(min(s, 0.05))
dt.datetime = Fixed
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
