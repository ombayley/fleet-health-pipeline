"""Tests for the silver step's I/O and wiring: bronze read, timings, write, report and main."""

import logging
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import DataFrame, SparkSession

from fleet_health_pipeline import to_silver
from fleet_health_pipeline.common.config import Config

BRONZE = "date string, time string, moteid int, temperature double"


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.master("local[1]").appName("test-silver-io").getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def bronze(spark: SparkSession, tmp_path: Path) -> tuple[DataFrame, Config]:
    """Write a 2-row bronze lake to ``tmp_path`` and read it back with ``read_bronze``."""
    cfg = Config(lake_dir=tmp_path)
    rows = [("2004-02-28", "00:59:16.02785", 1, 19.9), ("2004-02-28", "not-a-time", 2, 20.1)]
    spark.createDataFrame(rows, BRONZE).write.partitionBy("date").parquet(str(tmp_path / "bronze"))
    return to_silver.read_bronze(spark, cfg), cfg


def test_add_timings_parses_timestamp_and_adds_provenance(
    bronze: tuple[DataFrame, Config],
) -> None:
    df, _ = bronze
    out = {r.moteid: r for r in to_silver.add_timings(df).collect()}

    assert out[1].timestamp == datetime(2004, 2, 28, 0, 59, 16, 27850)
    assert out[2].timestamp is None  # unparseable time becomes null, not an error
    assert all(r.ingested_at is not None for r in out.values())
    assert all(r.source_file.endswith(".parquet") for r in out.values())


def test_write_silver_partitions_by_date_and_overwrites(
    spark: SparkSession, bronze: tuple[DataFrame, Config]
) -> None:
    df, cfg = bronze
    to_silver.write_silver(df, cfg)
    to_silver.write_silver(df, cfg)  # a rerun must replace, not append

    silver = cfg.lake_dir / "silver"
    assert (silver / "date=2004-02-28").is_dir()
    assert spark.read.parquet(str(silver)).count() == 2


def test_report_logs_row_count(
    bronze: tuple[DataFrame, Config], caplog: pytest.LogCaptureFixture
) -> None:
    df, _ = bronze
    with caplog.at_level(logging.INFO, logger=to_silver.__name__):
        to_silver.report(df)

    assert "rows: 2" in caplog.text


def test_main_runs_steps_in_order_and_stops_spark(monkeypatch: pytest.MonkeyPatch) -> None:
    session, df = MagicMock(), MagicMock()
    calls: list[str] = []
    monkeypatch.setattr(to_silver, "setup_logging", lambda: None)
    monkeypatch.setattr(to_silver, "get_session", lambda: session)
    monkeypatch.setattr(to_silver, "read_bronze", lambda s, c: calls.append("read") or df)
    monkeypatch.setattr(to_silver, "add_timings", lambda d: calls.append("timings") or d)
    for step in ("drop_bad_rows", "flag_invalid", "flag_dropouts_and_outliers"):
        monkeypatch.setattr(to_silver, step, lambda d, c, s=step: calls.append(s) or d)
    monkeypatch.setattr(to_silver, "write_silver", lambda d, c: calls.append("write"))
    monkeypatch.setattr(to_silver, "report", lambda d: calls.append("report"))

    to_silver.main()

    assert calls == [
        "read",
        "timings",
        "drop_bad_rows",
        "flag_invalid",
        "flag_dropouts_and_outliers",
        "write",
        "report",
    ]
    session.stop.assert_called_once()
