"""Load curated data into Postgres and perform warehouse DQ checks."""
from __future__ import annotations
import logging
import os
from typing import List, Tuple
import psycopg2
import pandas as pd
from psycopg2.extensions import connection as PGConn

logger = logging.getLogger(__name__)
if not logging.getLogger().handlers:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")


def _connect() -> PGConn:
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        dbname=os.getenv("POSTGRES_DB", "qcdh"),
        user=os.getenv("POSTGRES_USER", "airflow"),
        password=os.getenv("POSTGRES_PASSWORD", "airflow"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
    )
    conn.autocommit = True
    return conn


def ensure_schema_tables(schema_sql_path: str, tables_sql_path: str) -> None:
    with _connect() as conn, conn.cursor() as cur:
        for sql_file in [schema_sql_path, tables_sql_path]:
            with open(sql_file, "r", encoding="utf-8") as f:
                sql_text = f.read()
            logger.info("Executing SQL file: %s", sql_file)
            cur.execute(sql_text)


def load_parquet_to_postgres(parquet_path: str) -> int:
    """Bulk load curated parquet file into Postgres using COPY and upsert.

    Strategy:
      1. Read parquet to pandas.
      2. Create temp table with same columns.
      3. COPY dataframe into temp table using copy_from (via CSV buffer).
      4. INSERT .. ON CONFLICT from temp table into target.
    Returns affected row count.
    """
    if not os.path.exists(parquet_path):
        raise FileNotFoundError(parquet_path)

    df = pd.read_parquet(parquet_path)
    row_count = len(df)
    if row_count == 0:
        logger.warning("No rows to load.")
        return 0

    expected = {"batch_id", "product_id", "event_timestamp"}
    if not expected.issubset(df.columns):
        raise ValueError("Missing key columns in curated data")

    # Drop internal timestamp columns if appear
    cols = [c for c in df.columns if c not in {"created_at", "updated_at"}]

    with _connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE tmp_pqf (LIKE qcdh.production_quality_fact INCLUDING DEFAULTS INCLUDING INDEXES)")
        # Reduce columns to relevant subset present in curated data
        tmp_cols = ",".join(cols)

        # Prepare CSV in-memory
        import io
        buf = io.StringIO()
        df[cols].to_csv(buf, index=False, header=False)
        buf.seek(0)
        cur.copy_expert(f"COPY tmp_pqf ({tmp_cols}) FROM STDIN WITH (FORMAT CSV)", buf)

        assignments = ",".join([f"{c}=EXCLUDED.{c}" for c in cols if c not in ["batch_id", "product_id", "event_timestamp"]])
        insert_cols = ",".join(cols)
        cur.execute(
            f"""
            INSERT INTO qcdh.production_quality_fact ({insert_cols})
            SELECT {insert_cols} FROM tmp_pqf
            ON CONFLICT (batch_id, product_id, event_timestamp)
            DO UPDATE SET {assignments}, updated_at=NOW();
            """
        )
    logger.info("Bulk upserted %d rows into production_quality_fact via COPY", row_count)
    return row_count


def warehouse_dq(dq_sql_path: str, thresholds: dict | None = None) -> Tuple[bool, List[str]]:
    """Run DQ queries and evaluate thresholds.

    thresholds keys mapping:
      rowcount_violation -> must be 0
      null_key_violations -> must be 0
      duplicate_rows -> must be 0
      neg_m1/neg_m2/neg_m3 -> defaults allow 0
    """
    if thresholds is None:
        thresholds = {"rowcount_violation": 0, "null_key_violations": 0, "duplicate_rows": 0, "neg_m1": 0, "neg_m2": 0, "neg_m3": 0}

    with open(dq_sql_path, "r", encoding="utf-8") as f:
        # Split on semicolon but keep simple (queries small)
        raw = f.read().strip().strip(";")
    queries = [q for q in raw.split(";\n") if q.strip()]

    messages: List[str] = []
    passed = True
    with _connect() as conn, conn.cursor() as cur:
        for q in queries:
            cur.execute(q)
            res = cur.fetchone()
            if res and len(res) == 1:
                # single metric
                colname = cur.description[0].name
                value = res[0]
                limit = thresholds.get(colname)
                logger.info("DQ metric %s=%s (threshold=%s)", colname, value, limit)
                if limit is not None and value != limit:
                    # For rowcount_violation value must equal 0 else fail
                    if colname == "rowcount_violation" and value != 0:
                        passed = False
                        messages.append(f"Row count violation flag {value}")
                    elif colname in ["null_key_violations", "duplicate_rows"] and value > limit:
                        passed = False
                        messages.append(f"{colname} > {limit}: {value}")
                    elif colname.startswith("neg_") and value > limit:
                        passed = False
                        messages.append(f"Negative metric {colname}: {value}")
            else:
                logger.debug("Ignoring multi-column DQ query result for query: %s", q)

    return passed, messages
