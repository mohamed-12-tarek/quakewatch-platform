import os
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# Database used by integration tests (a throwaway local PostgreSQL, never the
# project's volume). Set BEFORE Spark starts: Python workers inherit this env.
for key, value in {
    "POSTGRES_HOST": "localhost",
    "POSTGRES_PORT": "5432",
    "POSTGRES_DB": "quakewatch_db",
    "POSTGRES_USER": "quakewatch",
    "POSTGRES_PASSWORD": "testpw",
}.items():
    os.environ.setdefault(key, value)
os.environ.setdefault("TZ", "UTC")


@pytest.fixture(scope="session")
def spark():
    """Local Spark session; skips when pyspark or a JVM is unavailable."""
    pytest.importorskip("pyspark")
    if shutil.which("java") is None:
        pytest.skip("Java is required to run Spark tests")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("quakewatch-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
