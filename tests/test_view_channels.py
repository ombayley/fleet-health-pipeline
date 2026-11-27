"""Tests for the per-mote channel plot script on a tiny silver DataFrame."""

from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from fleet_health_pipeline import view_channels
from fleet_health_pipeline.common.config import Config

SILVER = (
    "moteid int, timestamp timestamp, temperature double, humidity double, "
    "light double, voltage double"
)
T0 = datetime(2004, 3, 1, 12, 0, 0)


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = SparkSession.builder.master("local[1]").appName("test-view").getOrCreate()
    yield session
    session.stop()


def test_main_saves_one_png_per_mote(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = [
        (mote, T0 + timedelta(seconds=31 * i), 20.0, 40.0, 100.0, 2.7)
        for mote in (2, 1)
        for i in range(3)
    ]
    df = spark.createDataFrame(rows, SILVER)
    monkeypatch.setattr(view_channels, "get_session", lambda: spark)
    monkeypatch.setattr(spark, "stop", lambda: None)  # keep the shared test session alive
    monkeypatch.setattr(view_channels, "read_silver", lambda s: df)
    monkeypatch.setattr(view_channels, "Config", lambda: Config(data_dir=tmp_path))

    view_channels.main()

    assert sorted(p.name for p in (tmp_path / "plots").iterdir()) == ["mote_1.png", "mote_2.png"]
