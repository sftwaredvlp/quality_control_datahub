"""CLI script to summarize pipeline results inside the Airflow container.

Run (inside airflow container):
    python -m pipelines.verify_summary

Outputs JSON-like summary including:
  - parquet path & row count
  - postgres row count & sample rows
  - simple DQ re-check (duplicates, null keys)
"""
from __future__ import annotations
import os
import json
import psycopg2
import pandas as pd

PARQUET_PATH = "/opt/airflow/dags/data/curated/production_quality.parquet"


def main() -> None:
    summary: dict = {"parquet_path": PARQUET_PATH}
    if os.path.exists(PARQUET_PATH):
        try:
            df = pd.read_parquet(PARQUET_PATH)
            summary["parquet_rows"] = len(df)
        except Exception as e:
            summary["parquet_error"] = str(e)
    else:
        summary["parquet_exists"] = False

    try:
        conn = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            dbname=os.getenv("POSTGRES_DB", "qcdh"),
            user=os.getenv("POSTGRES_USER", "airflow"),
            password=os.getenv("POSTGRES_PASSWORD", "airflow"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
        )
        with conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM qcdh.production_quality_fact")
            summary["table_rows"] = cur.fetchone()[0]
            cur.execute("SELECT batch_id, product_id, event_timestamp, measure_1, batch_defect_rate, outlier_flag FROM qcdh.production_quality_fact LIMIT 5")
            sample = cur.fetchall()
            summary["sample"] = sample
            # quick DQ (duplicates & null keys)
            cur.execute("""
                WITH d AS (
                  SELECT batch_id, product_id, event_timestamp, COUNT(*) c
                  FROM qcdh.production_quality_fact
                  GROUP BY 1,2,3 HAVING COUNT(*)>1
                ) SELECT COUNT(*) FROM d
            """)
            summary["duplicate_rows"] = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM qcdh.production_quality_fact WHERE batch_id IS NULL OR product_id IS NULL OR event_timestamp IS NULL")
            summary["null_pk"] = cur.fetchone()[0]
    except Exception as e:
        summary["db_error"] = str(e)

    print(json.dumps(summary, default=str, indent=2))


if __name__ == "__main__":  # pragma: no cover
    main()
