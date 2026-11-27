"""Explicit Spark schemas for each layer, so nothing relies on schema inference."""

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

RAW_SCHEMA = StructType(
    [
        StructField("date", StringType()),
        StructField("time", StringType()),
        StructField("epoch", IntegerType()),
        StructField("moteid", IntegerType()),
        StructField("temperature", DoubleType()),
        StructField("humidity", DoubleType()),
        StructField("light", DoubleType()),
        StructField("voltage", DoubleType()),
    ]
)
