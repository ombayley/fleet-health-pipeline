"""Tests for the load step: column mapping, connection settings and wiring (no database needed)."""

from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession

from fleet_health_pipeline import to_postgres
from fleet_health_pipeline.common.config import Config
from fleet_health_pipeline.to_postgres import adapt_to_sql_naming

ENV = {
    "POSTGRES_HOST": "db",
    "POSTGRES_PORT": "5432",
    "POSTGRES_DB": "fleet",
    "POSTGRES_USER": "user",
    "POSTGRES_PASSWORD": "secret",
}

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


@pytest.fixture
def pg_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)


def test_read_silver_reads_lake(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spark.createDataFrame([(1,), (2,)], "moteid int").write.parquet(str(tmp_path / "silver"))
    monkeypatch.setattr(to_postgres, "Config", lambda: Config(lake_dir=tmp_path))

    assert to_postgres.read_silver(spark).count() == 2


@pytest.mark.usefixtures("pg_env")
def test_get_url_builds_jdbc_url_from_env() -> None:
    assert to_postgres.get_url() == "jdbc:postgresql://db:5432/fleet"


@pytest.mark.usefixtures("pg_env")
def test_ensure_schema_creates_raw_schema_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = MagicMock()
    connect = MagicMock(return_value=conn)
    monkeypatch.setattr(to_postgres.psycopg2, "connect", connect)

    to_postgres.ensure_schema()

    connect.assert_called_once_with(
        host="db", port="5432", dbname="fleet", user="user", password="secret"
    )
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.execute.assert_called_once_with("CREATE SCHEMA if NOT EXISTS raw")
    conn.close.assert_called_once()


@pytest.mark.usefixtures("pg_env")
def test_write_to_db_truncates_instead_of_dropping() -> None:
    df = MagicMock()

    to_postgres.write_to_db(df)

    df.write.jdbc.assert_called_once_with(
        "jdbc:postgresql://db:5432/fleet",
        "raw.readings",
        mode="overwrite",
        properties={
            "user": "user",
            "password": "secret",
            "driver": "org.postgresql.Driver",
            "truncate": "true",  # dropping would break dbt's stg_readings view
        },
    )


def test_main_loads_adapted_silver_and_stops_spark(monkeypatch: pytest.MonkeyPatch) -> None:
    session, silver, adapted = MagicMock(), MagicMock(), MagicMock()
    calls: list[str] = []
    monkeypatch.setattr(to_postgres, "setup_logging", lambda: None)
    monkeypatch.setattr(to_postgres, "get_session", lambda: session)
    monkeypatch.setattr(to_postgres, "ensure_schema", lambda: calls.append("schema"))
    monkeypatch.setattr(to_postgres, "read_silver", lambda s: calls.append("read") or silver)
    monkeypatch.setattr(to_postgres, "adapt_to_sql_naming", lambda d: adapted)
    write = MagicMock(side_effect=lambda d: calls.append("write"))
    monkeypatch.setattr(to_postgres, "write_to_db", write)

    to_postgres.main()

    assert calls == ["schema", "read", "write"]
    write.assert_called_once_with(adapted)
    session.stop.assert_called_once()
