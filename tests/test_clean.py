"""Tests for the silver (clean) step on small hand-built DataFrames."""

import logging
from collections.abc import Iterator
from datetime import datetime, timedelta

import pytest
from pyspark.sql import DataFrame, SparkSession

from fleet_health_pipeline.common.config import Config
from fleet_health_pipeline.to_silver import clean, drop_bad_rows, flag_invalid

SCHEMA = "moteid int, timestamp timestamp, temperature double, humidity double, voltage double"
T0 = datetime(2004, 3, 1, 12, 0, 0)
CFG = Config()


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.master("local[1]").appName("test-clean").getOrCreate()
    yield session
    session.stop()


def readings(spark: SparkSession, rows: list[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, SCHEMA)


def ok_row(moteid: int = 1, seconds: int = 0, temp: float = 20.0) -> tuple:
    return (moteid, T0 + timedelta(seconds=seconds), temp, 40.0, 2.7)


def test_drop_bad_rows_removes_duplicates_and_bad_moteids(
    spark: SparkSession, caplog: pytest.LogCaptureFixture
) -> None:
    rows = [ok_row(1), ok_row(1), ok_row(2), ok_row(55), (None, T0, 20.0, 40.0, 2.7)]
    with caplog.at_level(logging.INFO):
        out = drop_bad_rows(readings(spark, rows), CFG)

    assert sorted(r.moteid for r in out.collect()) == [1, 2]
    assert out.columns == readings(spark, rows).columns
    assert "dropped 1 exact duplicates" in caplog.text
    assert "dropped 2 rows with null or out-of-range moteid" in caplog.text


def test_flag_invalid_reasons(spark: SparkSession) -> None:
    rows = [
        (1, T0, 20.0, 40.0, 2.7),  # fine
        (2, T0, 122.0, 40.0, 2.7),  # impossible temperature
        (3, T0, 20.0, -4.0, 2.7),  # negative humidity
        (4, T0, 20.0, 40.0, 0.5),  # dead battery
        (5, T0, None, 40.0, 2.7),  # short row from PERMISSIVE read
        (6, None, 20.0, 40.0, 2.7),  # unparseable timestamp
    ]
    out = {r.moteid: r for r in flag_invalid(readings(spark, rows), CFG).collect()}

    assert out[1].is_valid is True
    assert out[1].invalid_reason is None
    assert out[2].invalid_reason == "temperature_out_of_range"
    assert out[3].invalid_reason == "humidity_out_of_range"
    assert out[4].invalid_reason == "voltage_out_of_range"
    assert out[5].invalid_reason == "missing_value"
    assert out[6].invalid_reason == "missing_value"
    assert not any(out[m].is_valid for m in range(2, 7))


def test_gap_detection_fires_on_30_minute_hole(spark: SparkSession) -> None:
    rows = [ok_row(1, 0), ok_row(1, 31), ok_row(1, 31 + 30 * 60), ok_row(2, 0)]
    out = clean(readings(spark, rows), CFG).orderBy("moteid", "timestamp").collect()

    assert [r.gap_s for r in out] == [None, 31, 1800, None]
    assert [r.is_dropout for r in out] == [False, False, True, False]


def test_outlier_flags_spike_and_ignores_invalid_rows(spark: SparkSession) -> None:
    steady = [ok_row(1, 30 * i, 20.0 + 0.1 * (i % 3)) for i in range(CFG.zscore_window)]
    impossible = (1, T0 + timedelta(seconds=30 * 20), 122.0, 40.0, 2.7)
    spike = ok_row(1, 30 * 21, 35.0)  # plausible on its own, but far from recent readings
    out = clean(readings(spark, [*steady, impossible, spike]), CFG).orderBy("timestamp").collect()

    assert [r.is_outlier for r in out] == [False] * (len(out) - 1) + [True]


def test_flat_window_does_not_raise(spark: SparkSession) -> None:
    rows = [ok_row(1, 30 * i) for i in range(5)]  # stddev 0 in every window
    out = clean(readings(spark, rows), CFG).collect()

    assert not any(r.is_outlier for r in out)


def test_empty_input_keeps_schema(spark: SparkSession) -> None:
    out = clean(readings(spark, []), CFG)

    assert out.count() == 0
    assert out.columns[-5:] == ["invalid_reason", "is_valid", "gap_s", "is_dropout", "is_outlier"]
