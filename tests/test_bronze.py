"""Tests for the bronze step: raw file read, parquet write, report and main wiring."""

import logging
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from fleet_health_pipeline import to_bronze
from fleet_health_pipeline.common.config import Config
from fleet_health_pipeline.common.schema import RAW_SCHEMA

RAW_LINES = [
    "2004-02-28 00:59:16.02785 3 1 19.9884 37.0933 45.08 2.69964",
    "2004-02-28 01:03:16.33393 11 1 19.3024 38.4629 45.08",  # short row: no voltage
]


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.master("local[1]").appName("test-bronze").getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def tmp_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Config:
    cfg = Config(raw_dir=tmp_path / "raw", lake_dir=tmp_path / "lake")
    cfg.raw_dir.mkdir()
    (cfg.raw_dir / "data.txt").write_text("\n".join(RAW_LINES) + "\n")
    monkeypatch.setattr(to_bronze, "Config", lambda: cfg)
    return cfg


def test_get_df_applies_raw_schema_and_keeps_short_rows(
    spark: SparkSession, tmp_config: Config
) -> None:
    rows = to_bronze.get_df(spark).collect()

    assert len(rows) == 2
    assert to_bronze.get_df(spark).schema == RAW_SCHEMA
    assert rows[0].voltage == pytest.approx(2.69964)
    assert rows[1].voltage is None  # PERMISSIVE: missing field becomes null, row is kept


def test_write_parquet_partitions_by_date_and_overwrites(
    spark: SparkSession, tmp_config: Config
) -> None:
    df = to_bronze.get_df(spark)
    to_bronze.write_parquet(df)
    to_bronze.write_parquet(df)  # a rerun must replace, not append

    bronze = tmp_config.lake_dir / "bronze"
    assert (bronze / "date=2004-02-28").is_dir()
    assert spark.read.parquet(str(bronze)).count() == 2


def test_report_logs_row_count(
    spark: SparkSession, tmp_config: Config, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.INFO, logger=to_bronze.__name__):
        to_bronze.report(to_bronze.get_df(spark))

    assert "rows: 2" in caplog.text


def test_main_reads_writes_reports_and_stops_spark(monkeypatch: pytest.MonkeyPatch) -> None:
    session, df = MagicMock(), MagicMock()
    calls: list[str] = []
    monkeypatch.setattr(to_bronze, "setup_logging", lambda: None)
    monkeypatch.setattr(to_bronze, "get_session", lambda: session)
    monkeypatch.setattr(to_bronze, "get_df", lambda s: calls.append("read") or df)
    monkeypatch.setattr(to_bronze, "write_parquet", lambda d: calls.append("write"))
    monkeypatch.setattr(to_bronze, "report", lambda d: calls.append("report"))

    to_bronze.main()

    assert calls == ["read", "write", "report"]
    session.stop.assert_called_once()


def test_main_stops_spark_when_a_step_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    session = MagicMock()

    def failing_read(_: SparkSession) -> None:
        raise RuntimeError("read failed")

    monkeypatch.setattr(to_bronze, "setup_logging", lambda: None)
    monkeypatch.setattr(to_bronze, "get_session", lambda: session)
    monkeypatch.setattr(to_bronze, "get_df", failing_read)

    with pytest.raises(RuntimeError, match="read failed"):
        to_bronze.main()
    session.stop.assert_called_once()
