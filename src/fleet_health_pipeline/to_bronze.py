#!/usr/bin/env python3
"""Bronze step: read the raw Intel Berkeley file into the bronze lake as parquet.

Data is unchanged except for typing.

Author: O. Bayley
"""

import io
import logging
from contextlib import redirect_stdout

from pyspark.sql import DataFrame, SparkSession

from fleet_health_pipeline.common.config import Config
from fleet_health_pipeline.common.schema import RAW_SCHEMA
from fleet_health_pipeline.common.session import get_session
from fleet_health_pipeline.common.setup_logging import setup_logging

logger = logging.getLogger(__name__)


def get_df(spark: SparkSession) -> DataFrame:
    """Return a DataFrame from the raw intel Berkeley file."""
    return (
        spark.read.option("inferSchema", "false")
        .option("sep", " ")
        .option("header", False)
        .option("mode", "PERMISSIVE")  # bad or short rows become nulls instead of crashing
        .schema(RAW_SCHEMA)
        .csv(str(Config().raw_dir / "data.txt"))
    )


def write_parquet(df: DataFrame) -> None:
    """Write parquet to ``config.lake_dir``."""
    (
        df.repartition("date")
        .write.mode("overwrite")  # reruns replace the output instead of duplicating it
        .partitionBy("date")
        .parquet(str(Config().lake_dir / "bronze"))
    )


def report(df: DataFrame) -> None:
    """Log the schema, min/median/max, first 5 rows and row count of ``df``."""
    buf = io.StringIO()
    with redirect_stdout(buf):  # printSchema/show print instead of returning text
        df.printSchema()
        df.summary("min", "50%", "max").show()
        df.show(5)
    logger.info("report:\n%s\nrows: %d", buf.getvalue(), df.count())


def main() -> None:
    """Main function for ingesting raw data and saving to bronze lake.

    - Read ``config.raw_dir / "data.txt"`` with PySpark, using the explicit schema in ``schema.py``.
    - Write as parquet to ``config.lake_dir / "bronze"`` partitioned by date.
    """
    setup_logging()
    spark = get_session()
    try:
        df = get_df(spark)
        write_parquet(df)
        report(df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
