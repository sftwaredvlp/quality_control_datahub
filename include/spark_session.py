"""Spark session utility.

Provides a singleton SparkSession configured for local development.
"""
from __future__ import annotations
from pyspark.sql import SparkSession
from functools import lru_cache
import logging

logger = logging.getLogger(__name__)

@lru_cache(maxsize=1)
def get_spark(app_name: str = "qcdh") -> SparkSession:
    """Return (singleton) SparkSession in local mode.

    Parameters
    ----------
    app_name: str
        Spark application name.
    """
    logger.info("Creating SparkSession (if not cached)...")
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    return spark
