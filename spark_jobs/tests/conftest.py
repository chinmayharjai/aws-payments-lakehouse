"""Shared Spark session for the transform tests.

Session-scoped: creating a SparkSession costs several seconds of JVM startup, and
paying that per test would make the suite too slow to run on every commit. One
local[2] session is enough to exercise the transformation logic — these tests
assert correctness on tiny hand-built DataFrames, not performance, so a
two-core local session is the right size.
"""

from __future__ import annotations

import pytest

try:
    from pyspark.sql import SparkSession
    _SPARK_AVAILABLE = True
except ImportError:
    _SPARK_AVAILABLE = False


@pytest.fixture(scope="session")
def spark():
    if not _SPARK_AVAILABLE:
        pytest.skip("pyspark not installed")

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("transform-tests")
        .config("spark.sql.shuffle.partitions", "2")
        # 2, not the default 200. On a local session with a handful of rows, 200
        # shuffle partitions means 200 empty tasks per shuffle and a suite that
        # spends its time in scheduler overhead.
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Pinned UTC so the event-date and windowing tests are not at the mercy of
        # the CI runner's timezone — a test that passes in London and fails in
        # Mumbai is worse than no test.
        .getOrCreate()
    )
    yield session
    session.stop()
