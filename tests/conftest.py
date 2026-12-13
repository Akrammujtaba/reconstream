import os
import sys
import time

import pytest

# Spark returns naive datetimes in the Python process's local zone; pin it to UTC.
os.environ["TZ"] = "UTC"
time.tzset()
# Make Spark's Python workers use the same interpreter as the test runner.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("reconstream-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        # One session runs the whole suite: thousands of tiny jobs. Spark keeps the
        # last 1000 jobs, stages and SQL plans for its status store even with the UI
        # off, and on the default 1g heap that ran out of memory near the end of the
        # suite, which then failed whatever test happened to be running. Tests never
        # read that history, so keep only a little of it and give the driver headroom.
        .config("spark.driver.memory", "2g")
        .config("spark.ui.retainedJobs", "50")
        .config("spark.ui.retainedStages", "50")
        .config("spark.sql.ui.retainedExecutions", "50")
        .getOrCreate()
    )
    yield session
    session.stop()
