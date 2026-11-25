#!/usr/bin/env python3
"""Retrieve the Spark session for the pipeline.

Author: O. Bayley
"""

from pyspark.sql import SparkSession

from fleet_health_pipeline.common.config import Config


def get_session() -> SparkSession:
    """Return a Spark Session object for fleet-health."""
    return SparkSession.builder.appName(Config().app_name).getOrCreate()
