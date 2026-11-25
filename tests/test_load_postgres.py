"""Tests for the load step's column mapping (no database needed)."""

from collections.abc import Iterator
from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from fleet_health_pipeline.to_postgres import adapt_to_sql_naming

SILVER = (
    "moteid int, timestamp timestamp, temperature double, humidity double, light double, "
    "voltage double, invalid_reason string, is_valid boolean, gap_s long, date string"
)


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.master("local[1]").appName("test-load").getOrCreate()
    yield session
    session.stop()


def test_to_readings_matches_dbt_contract(spark: SparkSession) -> None:
    ts = datetime(2004, 3, 1, 12, 0, 0)
    row = (1, ts, 20.0, 40.0, 100.0, 2.7, None, True, 31, "2004-03-01")
    out = adapt_to_sql_naming(spark.createDataFrame([row], SILVER))

    assert out.columns == [
        "reading_ts",
        "moteid",
        "temperature",
        "humidity",
        "light",
        "voltage",
        "is_valid",
        "invalid_reason",
    ]
    assert out.first().reading_ts == ts
