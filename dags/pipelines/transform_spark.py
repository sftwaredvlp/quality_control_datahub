"""Spark transformation logic with data quality checks.
"""
from __future__ import annotations
import logging
import os
from typing import Tuple

from pyspark.sql import DataFrame, functions as F, types as T
from include.spark_session import get_spark

logger = logging.getLogger(__name__)
if not logging.getLogger().handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")

RAW_FILE_ENV_KEY = "KAGGLE_DATA_FILE"  # optional override via env/Variable

SCHEMA = T.StructType([
    T.StructField("batch_id", T.StringType(), True),
    T.StructField("product_id", T.StringType(), True),
    T.StructField("event_timestamp", T.StringType(), True),  # will cast to timestamp
    T.StructField("measure_1", T.DoubleType(), True),
    T.StructField("measure_2", T.DoubleType(), True),
    T.StructField("measure_3", T.DoubleType(), True),
    T.StructField("defect_flag", T.BooleanType(), True),
    T.StructField("defect_reason", T.StringType(), True),
])

NUMERIC_COLUMNS = ["measure_1", "measure_2", "measure_3"]


def _read_raw(spark_path: str) -> DataFrame:
    spark = get_spark()
    logger.info("Reading raw CSV: %s", spark_path)
    df = (spark.read.option("header", True).schema(SCHEMA).csv(spark_path))
    return df


def _clean_and_cast(df: DataFrame) -> DataFrame:
    df2 = df
    # Trim strings
    for c in ["batch_id", "product_id", "defect_reason"]:
        if c in df2.columns:
            df2 = df2.withColumn(c, F.trim(F.col(c)))
    # Cast timestamp
    if "event_timestamp" in df2.columns:
        df2 = df2.withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    # Null / negative handling: mark negative numeric values as null and flag later
    for c in NUMERIC_COLUMNS:
        if c in df2.columns:
            df2 = df2.withColumn(c, F.when(F.col(c) < 0, None).otherwise(F.col(c)))
    return df2


def _feature_engineering(df: DataFrame) -> DataFrame:
    """Add derived features: batch_defect_rate, outlier_flag."""
    window_grp = ["batch_id", "product_id"]
    # Aggregate defect rate
    agg = df.groupBy(*window_grp).agg(F.avg(F.col("defect_flag").cast("int")).alias("batch_defect_rate"))
    df = df.join(agg, on=window_grp, how="left")

    # z-score on measure_1 (handle case stddev is null/zero)
    stats = df.agg(F.mean("measure_1").alias("m1_mean"), F.stddev("measure_1").alias("m1_std")).collect()[0]
    m1_mean = stats["m1_mean"] if stats["m1_mean"] is not None else 0.0
    m1_std = stats["m1_std"] if stats["m1_std"] not in (None, 0.0) else 1.0
    df = df.withColumn(
        "outlier_flag",
        F.when((F.col("measure_1") - F.lit(m1_mean)).abs() > F.lit(3 * m1_std), F.lit(True)).otherwise(F.lit(False))
    )
    return df


def _dq_checks(df: DataFrame) -> Tuple[bool, list]:
    """Run basic DQ checks and return (passed, messages)."""
    messages = []
    passed = True

    row_count = df.count()
    if row_count == 0:
        passed = False
        messages.append("Row count is zero")

    # Primary key nulls
    pk_nulls = df.filter(F.col("batch_id").isNull() | F.col("product_id").isNull() | F.col("event_timestamp").isNull()).count()
    if pk_nulls > 0:
        passed = False
        messages.append(f"Primary key null count: {pk_nulls}")

    # Numeric reasonable range (example 0 <= measure <= 1e6)
    for c in NUMERIC_COLUMNS:
        if c in df.columns:
            bad = df.filter((F.col(c) < 0) | (F.col(c) > 1_000_000)).count()
            if bad > 0:
                passed = False
                messages.append(f"Out of range values in {c}: {bad}")

    # Duplicates
    dupes = df.groupBy("batch_id", "product_id", "event_timestamp").count().filter(F.col("count") > 1).count()
    if dupes > 0:
        passed = False
        messages.append(f"Duplicate PK rows: {dupes}")

    return passed, messages


def run_transform(raw_path: str, curated_dir: str = "/opt/airflow/dags/data/curated") -> str:
    """Main entry: transform raw CSV to curated parquet.

    Returns path to parquet file.
    """
    os.makedirs(curated_dir, exist_ok=True)
    df = _read_raw(raw_path)
    df = _clean_and_cast(df)
    df = _feature_engineering(df)

    ok, msgs = _dq_checks(df)
    if not ok:
        logger.error("Data quality failed: %s", msgs)
        raise ValueError("Spark DQ checks failed: " + "; ".join(msgs))
    else:
        logger.info("Spark DQ passed")

    output_path = os.path.join(curated_dir, "production_quality.parquet")
    df.write.mode("overwrite").parquet(output_path)
    logger.info("Curated parquet written: %s", output_path)
    return output_path
