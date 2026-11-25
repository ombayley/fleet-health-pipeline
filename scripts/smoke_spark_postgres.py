"""Smoke test for the Docker stack: Spark writes a 3-row table to Postgres over JDBC.

Run with ``make smoke``, then check it with ``make psql`` -> ``select * from public.smoke_test;``.
"""

import os

from pyspark.sql import SparkSession


def main() -> None:
    """Write ``public.smoke_test`` using the ``POSTGRES_*`` environment variables."""
    env = os.environ
    url = f"jdbc:postgresql://{env['POSTGRES_HOST']}:{env['POSTGRES_PORT']}/{env['POSTGRES_DB']}"
    spark = SparkSession.builder.appName("smoke").getOrCreate()
    df = spark.createDataFrame([(1, 20.5), (2, 21.0), (3, 19.8)], ["moteid", "temperature"])
    df.write.jdbc(
        url,
        "public.smoke_test",
        mode="overwrite",
        properties={
            "user": env["POSTGRES_USER"],
            "password": env["POSTGRES_PASSWORD"],
            "driver": "org.postgresql.Driver",
        },
    )
    spark.stop()


if __name__ == "__main__":
    main()
