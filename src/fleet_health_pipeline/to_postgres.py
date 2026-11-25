"""Load step: write the silver parquet into Postgres (``raw`` schema) over JDBC for dbt."""

import logging
import os

import psycopg2
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fleet_health_pipeline.common.config import Config
from fleet_health_pipeline.common.session import get_session
from fleet_health_pipeline.common.setup_logging import setup_logging

logger = logging.getLogger(__name__)
SCHEMA = "raw"
TABLE = f"{SCHEMA}.readings"


def read_silver(spark: SparkSession) -> DataFrame:
    """Read the parquet file and return a DataFrame."""
    return spark.read.parquet(str(Config().lake_dir / "silver"))


def adapt_to_sql_naming(df: DataFrame) -> DataFrame:
    """Select and rename silver columns to match ``dbt/models/staging/stg_readings.sql``.

    Args:
        df: Silver readings.

    Returns:
        ``reading_ts, moteid, temperature, humidity, light, voltage, is_valid, invalid_reason``.
    """
    return df.select(
        F.col("timestamp").alias("reading_ts"),
        "moteid",
        "temperature",
        "humidity",
        "light",
        "voltage",
        "is_valid",
        "invalid_reason",
    )


def get_url() -> str:
    """Build the JDBC URL from the ``POSTGRES_*`` environment variables."""
    env = os.environ
    return f"jdbc:postgresql://{env['POSTGRES_HOST']}:{env['POSTGRES_PORT']}/{env['POSTGRES_DB']}"


def ensure_schema() -> None:
    """Create the ``raw`` schema if missing; Spark's JDBC writer can't create schemas."""
    env = os.environ
    conn = psycopg2.connect(
        host=env["POSTGRES_HOST"],
        port=env["POSTGRES_PORT"],
        dbname=env["POSTGRES_DB"],
        user=env["POSTGRES_USER"],
        password=env["POSTGRES_PASSWORD"],
    )
    try:
        with conn, conn.cursor() as cur:  # `with conn` commits on success
            cur.execute(f"CREATE SCHEMA if NOT EXISTS {SCHEMA}")
    finally:
        conn.close()


def write_to_db(df: DataFrame) -> None:
    """Write ``df`` to ``raw.readings``, replacing its rows."""
    env = os.environ
    df.write.jdbc(
        get_url(),
        TABLE,
        mode="overwrite",
        properties={
            "user": env["POSTGRES_USER"],
            "password": env["POSTGRES_PASSWORD"],
            "driver": "org.postgresql.Driver",
            "truncate": "true",  # truncate, not drop: dbt's stg_readings view depends on this table
        },
    )


def main() -> None:
    """Read silver files and load it into the PostgresSQL server.

    - Build the JDBC URL from the ``POSTGRES_*`` environment variables (see ``.env.example``).
    - Write data from the silver data lake to ``raw.readings`` on the Postgres server
      with ``mode="overwrite"``.
    """
    setup_logging()
    spark = get_session()
    try:
        ensure_schema()
        df = read_silver(spark)
        df = adapt_to_sql_naming(df)
        write_to_db(df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
