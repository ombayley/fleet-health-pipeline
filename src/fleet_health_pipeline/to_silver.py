#!/usr/bin/env python3
"""Silver step: deduplicate and flag bad readings in the bronze parquet.

Author: O. Bayley
"""

import io
import logging
from contextlib import redirect_stdout

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from fleet_health_pipeline.common.config import Config
from fleet_health_pipeline.common.session import get_session
from fleet_health_pipeline.common.setup_logging import setup_logging

logger = logging.getLogger(__name__)


def read_bronze(spark: SparkSession, cfg: Config) -> DataFrame:
    """Read the parquet file and return a DataFrame."""
    return spark.read.parquet(str(cfg.lake_dir / "bronze"))


def add_timings(df: DataFrame) -> DataFrame:
    """Add timings column to ``df``."""
    return df.select(
        "*",
        F.try_to_timestamp(F.concat_ws(" ", "date", "time")).alias("timestamp"),
        F.current_timestamp().alias("ingested_at"),
        F.col("_metadata.file_path").alias("source_file"),
    )


def drop_bad_rows(df: DataFrame, cfg: Config) -> DataFrame:
    """Drop exact duplicates and rows whose ``moteid`` is null or not in 1..``max_moteid``.

    Logs how many rows each rule removed (this runs three counts over ``df``).

    Args:
        df: Bronze readings with at least a ``moteid`` column.
        cfg: Supplies ``max_moteid``.

    Returns:
        ``df`` minus the dropped rows; same columns.
    """
    n_in = df.count()
    deduped = df.dropDuplicates()
    n_deduped = deduped.count()
    kept = deduped.filter(F.col("moteid").between(1, cfg.max_moteid))  # null moteid -> dropped
    n_out = kept.count()
    logger.info("dropped %d exact duplicates", n_in - n_deduped)
    logger.info("dropped %d rows with null or out-of-range moteid", n_deduped - n_out)
    return kept


def flag_invalid(df: DataFrame, cfg: Config) -> DataFrame:
    """Add ``invalid_reason`` (string, null when fine) and ``is_valid`` (bool).

    A row with several problems gets only the first matching reason, in the order below.

    Args:
        df: Readings with ``timestamp``, ``temperature``, ``humidity``, ``voltage``.
        cfg: Supplies the valid ranges.

    Returns:
        ``df`` plus ``invalid_reason`` and ``is_valid``.
    """
    readings = ["timestamp", "temperature", "humidity", "voltage"]

    def outside(col: str, bounds: tuple[float, float]) -> Column:
        return ~F.col(col).between(*bounds)

    reason = (
        F.when(F.greatest(*[F.col(c).isNull() for c in readings]), "missing_value")
        .when(outside("temperature", cfg.temperature_range), "temperature_out_of_range")
        .when(outside("humidity", cfg.humidity_range), "humidity_out_of_range")
        .when(outside("voltage", cfg.voltage_range), "voltage_out_of_range")
    )
    return df.withColumns({"invalid_reason": reason, "is_valid": reason.isNull()})


def flag_dropouts_and_outliers(df: DataFrame, cfg: Config) -> DataFrame:
    """Add per-mote ``gap_s``, ``is_dropout`` and ``is_outlier`` columns.

    ``gap_s`` is seconds since the mote's previous reading (null for its first).
    ``is_outlier`` compares temperature with the mean/stddev of the previous
    ``zscore_window`` valid readings, so invalid values don't distort the stats.

    Args:
        df: Output of :func:`flag_invalid`.
        cfg: Supplies the gap, window and z-score thresholds.

    Returns:
        ``df`` plus ``gap_s`` (long), ``is_dropout`` (bool), ``is_outlier`` (bool).
    """
    by_time = Window.partitionBy("moteid").orderBy("timestamp")
    previous = by_time.rowsBetween(-cfg.zscore_window, -1)  # excludes the current row
    valid_temp = F.when(F.col("is_valid"), F.col("temperature"))
    gap_s = F.unix_seconds("timestamp") - F.unix_seconds(F.lag("timestamp").over(by_time))
    # try_divide: a flat window has stddev 0, which would raise under ANSI mode
    z = F.try_divide(
        valid_temp - F.avg(valid_temp).over(previous), F.stddev(valid_temp).over(previous)
    )
    return df.withColumns(
        {
            "gap_s": gap_s,
            "is_dropout": F.coalesce(gap_s > cfg.dropout_gap_s, F.lit(False)),
            "is_outlier": F.coalesce(F.abs(z) > cfg.zscore_threshold, F.lit(False)),
        }
    )


def clean(df: DataFrame, cfg: Config) -> DataFrame:
    """Turn bronze readings into silver: drop bad rows, then flag the rest.

    Args:
        df: Bronze readings.
        cfg: Thresholds.

    Returns:
        Silver readings with ``invalid_reason``, ``is_valid``, ``gap_s``,
        ``is_dropout`` and ``is_outlier`` added.
    """
    return flag_dropouts_and_outliers(flag_invalid(drop_bad_rows(df, cfg), cfg), cfg)


def write_silver(df: DataFrame, cfg: Config) -> None:
    """Write parquet to ``config.lake_dir``."""
    (
        df.repartition("date")
        .write.mode("overwrite")  # reruns replace the output instead of duplicating it
        .partitionBy("date")
        .parquet(str(cfg.lake_dir / "silver"))
    )


def report(df: DataFrame) -> None:
    """Report rough info on the df."""
    buf = io.StringIO()
    with redirect_stdout(buf):  # printSchema/show print instead of returning text
        df.printSchema()
        df.summary("min", "50%", "max").show()
        df.show(5)
    logger.info("report:\n%s\nrows: %d", buf.getvalue(), df.count())


def main() -> None:
    """Read bronze, clean it and write silver.

    - Add``timestamp`` column by combining ``date`` + ``time`` into one.
    - Add ``ingested_at`` and ``source_file`` metadata columns.
    - Drop exact duplicates; drop null or out-of-range ``moteid`` (> 54), logging the counts.
    - Flag, don't delete, impossible values: add ``is_valid`` and ``invalid_reason``.
    - Per-mote windows ordered by time: ``lag()`` gap -> dropout flag; rolling z-score -> outlier.
    - Write parquet to ``config.lake_dir / "silver"`` partitioned by date.
    """
    setup_logging()
    cfg = Config()
    spark = get_session()
    try:
        df = read_bronze(spark, cfg)
        df = add_timings(df)
        df = drop_bad_rows(df, cfg)
        df = flag_invalid(df, cfg)
        df = flag_dropouts_and_outliers(df, cfg)
        write_silver(df, cfg)
        report(df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
