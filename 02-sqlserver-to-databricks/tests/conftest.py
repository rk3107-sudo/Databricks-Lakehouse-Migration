import os
import sys
import time

import pytest
from pyspark.sql import SparkSession

# Naive Python datetimes are interpreted in the process time zone -> pin to UTC
os.environ["TZ"] = "UTC"
time.tzset()

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

# Delta MERGE tests need the Delta jars from Maven (works in Codespaces / GitHub Actions).
# Enable with:  RUN_DELTA_TESTS=1 pytest
DELTA_ENABLED = os.getenv("RUN_DELTA_TESTS") == "1"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("migration-toolkit-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
    )
    if DELTA_ENABLED:
        from delta import configure_spark_with_delta_pip

        builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        builder = configure_spark_with_delta_pip(builder)
    s = builder.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def pytest_collection_modifyitems(config, items):
    if DELTA_ENABLED:
        return
    skip = pytest.mark.skip(reason="set RUN_DELTA_TESTS=1 to run Delta MERGE tests")
    for item in items:
        if "delta" in item.keywords:
            item.add_marker(skip)
