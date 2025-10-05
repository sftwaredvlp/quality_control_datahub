"""Airflow DAG orchestrating quality control data pipeline."""
from __future__ import annotations
import os
from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

from pipelines.ingest import list_kaggle_files, download_to_raw
from pipelines.transform_spark import run_transform
from pipelines.load_postgres import ensure_schema_tables, load_parquet_to_postgres, warehouse_dq
import psycopg2
import time

# Logging
logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/dags/data")
RAW_DIR = os.path.join(DATA_DIR, "raw")
CURATED_DIR = os.path.join(DATA_DIR, "curated")
SQL_DIR = "/opt/airflow/dags/sql"


def _ingest_callable(**context):  # type: ignore
    # Backward compatibility: allow old variable KAGGLE_DATA_FILE; prefer new KAGGLE_FILE_PATH
    desired = Variable.get("KAGGLE_FILE_PATH", default_var=None) or \
        Variable.get("KAGGLE_DATA_FILE", default_var=None)
    path = download_to_raw(desired, RAW_DIR)
    context['ti'].xcom_push(key='raw_path', value=path)


def _transform_callable(**context):  # type: ignore
    raw_path = context['ti'].xcom_pull(key='raw_path', task_ids='ingest_raw')
    parquet_path = run_transform(raw_path, CURATED_DIR)
    context['ti'].xcom_push(key='parquet_path', value=parquet_path)


def _create_schema_tables_callable(**_):  # type: ignore
    ensure_schema_tables(os.path.join(SQL_DIR, 'create_schema.sql'), os.path.join(SQL_DIR, 'create_tables.sql'))


def _load_callable(**context):  # type: ignore
    parquet_path = context['ti'].xcom_pull(key='parquet_path', task_ids='spark_transform')
    load_parquet_to_postgres(parquet_path)


def _dq_callable(**_):  # type: ignore
    dq_sql = os.path.join(SQL_DIR, 'dq_checks.sql')
    ok, msgs = warehouse_dq(dq_sql)
    if not ok:
        logger.error("Warehouse DQ failed. Violations: %s", msgs)
        raise ValueError(f"Warehouse DQ failed: {msgs}")
    # store status in XCom-like global for verification (simple attribute)
    globals()["_LAST_DQ_STATUS"] = {"ok": ok, "messages": msgs}


def _verification_callable(**context):  # type: ignore
    start = time.time()
    row_count = None
    sample_rows = []
    dq_info = globals().get("_LAST_DQ_STATUS", {"ok": None, "messages": []})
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
            row_count = cur.fetchone()[0]
            cur.execute("SELECT batch_id, product_id, event_timestamp, measure_1, batch_defect_rate, outlier_flag FROM qcdh.production_quality_fact LIMIT 5")
            sample_rows = cur.fetchall()
    except Exception as e:
        logger.error("Verification DB access failed: %s", e)
        raise
    elapsed = time.time() - start
    logger.info("VERIFICATION REPORT -> row_count=%s dq_ok=%s dq_messages=%s elapsed_sec=%.3f sample=%s", row_count, dq_info.get('ok'), dq_info.get('messages'), elapsed, sample_rows)
    # Push minimal data to XCom for external usage
    context['ti'].xcom_push(key='verification_summary', value={
        'row_count': row_count,
        'dq_ok': dq_info.get('ok'),
        'dq_messages': dq_info.get('messages'),
        'sample': sample_rows,
        'elapsed_sec': elapsed,
    })

with DAG(
    dag_id="quality_control_dag",
    default_args=DEFAULT_ARGS,
    schedule_interval=None,  # or '@daily'
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["quality", "spark", "kaggle"],
) as dag:

    list_kaggle_files_task = PythonOperator(
        task_id="list_kaggle_files", python_callable=list_kaggle_files
    )

    ingest_raw = PythonOperator(
        task_id="ingest_raw", python_callable=_ingest_callable
    )

    spark_transform = PythonOperator(
        task_id="spark_transform", python_callable=_transform_callable
    )

    create_schema_tables = PythonOperator(
        task_id="create_schema_tables", python_callable=_create_schema_tables_callable
    )

    load_to_postgres = PythonOperator(
        task_id="load_to_postgres", python_callable=_load_callable
    )

    dq_checks_in_warehouse = PythonOperator(
        task_id="dq_checks_in_warehouse", python_callable=_dq_callable
    )

    verification = PythonOperator(
        task_id="verification", python_callable=_verification_callable
    )

    list_kaggle_files_task >> ingest_raw >> spark_transform >> create_schema_tables >> load_to_postgres >> dq_checks_in_warehouse >> verification
