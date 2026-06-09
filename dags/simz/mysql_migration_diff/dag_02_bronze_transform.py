"""
SIMZ DAG 02 - Bronze Layer Transformation (MySQL Migration Diff)

Lê os Parquets brutos de cada (source, table) do bucket RAW, adiciona colunas
de proveniência (_source, _table, _ingested_at) e regrava no bucket Bronze.

Layout Bronze:
  bronze/simz/mysql_diff/source={antiga|nova}/table={nome}/data.parquet
  bronze/simz/mysql_diff/source={antiga|nova}/table={nome}/metadata.json
  (metadata.json é copiado intacto do RAW para facilitar acesso no Silver)
"""

from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago

DATASET = "simz_mysql_migration_diff"
SOURCES = ["antiga", "nova"]

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

DAG_ID = "simz_dag_02_bronze_transform"
RAW_DAG_ID = "simz_dag_01_raw_ingestion"

from lakehouse_utils import (
    get_s3_client as _get_s3_client,
)
from lakehouse_utils import (
    write_pipeline_audit as _write_audit,
)


def _list_tables(s3, source: str) -> list[str]:
    prefix = f"simz/mysql_diff/source={source}/"
    paginator = s3.get_paginator("list_objects_v2")
    tables = set()
    for page in paginator.paginate(Bucket="raw", Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            # cp["Prefix"] == "simz/mysql_diff/source=antiga/table=foo/"
            part = cp["Prefix"].rstrip("/").split("/")[-1]
            if part.startswith("table="):
                tables.add(part[len("table="):])
    return sorted(tables)


def transform_to_bronze(**context) -> None:
    import io

    import pandas as pd

    s3 = _get_s3_client()
    ingested_at = pd.Timestamp.now()
    total_rows = 0
    processed = []

    for source in SOURCES:
        tables = _list_tables(s3, source)
        print(f"[{source}] {len(tables)} tables to process: {tables}")

        for table in tables:
            raw_key = f"simz/mysql_diff/source={source}/table={table}/data.parquet"
            meta_key = f"simz/mysql_diff/source={source}/table={table}/metadata.json"

            raw_obj = s3.get_object(Bucket="raw", Key=raw_key)
            df = pd.read_parquet(io.BytesIO(raw_obj["Body"].read()))

            df["_source"] = source
            df["_table"] = table
            df["_ingested_at"] = ingested_at

            buf = io.BytesIO()
            df.to_parquet(buf, index=False, engine="pyarrow",
                          coerce_timestamps="us", allow_truncated_timestamps=True)
            buf.seek(0)

            bronze_parquet_key = f"simz/mysql_diff/source={source}/table={table}/data.parquet"
            s3.put_object(
                Bucket="bronze",
                Key=bronze_parquet_key,
                Body=buf.getvalue(),
                ContentType="application/octet-stream",
            )

            # Copy metadata.json verbatim from RAW to Bronze
            try:
                meta_obj = s3.get_object(Bucket="raw", Key=meta_key)
                s3.put_object(
                    Bucket="bronze",
                    Key=f"simz/mysql_diff/source={source}/table={table}/metadata.json",
                    Body=meta_obj["Body"].read(),
                    ContentType="application/json",
                )
            except s3.exceptions.NoSuchKey:
                pass

            total_rows += len(df)
            processed.append(f"{source}/{table}")
            print(f"[{source}] {table}: {len(df):,} rows → bronze")

    context["task_instance"].xcom_push(key="processed", value=processed)
    context["task_instance"].xcom_push(key="total_rows", value=total_rows)
    print(f"Bronze complete. {len(processed)} (source, table) pairs, {total_rows:,} total rows")


def _gate_trigger(**context) -> bool:
    if not context["dag_run"].conf.get("trigger_next", True):
        return False
    processed = context["task_instance"].xcom_pull(
        task_ids="transform_to_bronze", key="processed") or []
    return bool(processed)


def write_pipeline_audit(**context) -> None:
    processed = context["task_instance"].xcom_pull(
        task_ids="transform_to_bronze", key="processed") or []
    total_rows = context["task_instance"].xcom_pull(
        task_ids="transform_to_bronze", key="total_rows") or 0
    _write_audit(
        dag_id=context["dag"].dag_id,
        run_id=context["run_id"],
        layer="bronze",
        status="success" if processed else "skipped",
        row_count=total_rows,
        notes=f"dataset={DATASET} pairs={len(processed)}",
    )


with DAG(
    dag_id=DAG_ID,
    description="[SIMZ] Bronze — enriquece parquets MySQL com metadados de proveniência",
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["simz", "mysql", "migration", "diff", "bronze"],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    transform = PythonOperator(
        task_id="transform_to_bronze",
        python_callable=transform_to_bronze,
    )

    audit = PythonOperator(
        task_id="write_pipeline_audit",
        python_callable=write_pipeline_audit,
        trigger_rule="all_done",
    )

    gate = ShortCircuitOperator(
        task_id="gate_trigger",
        python_callable=_gate_trigger,
    )

    trigger_silver = TriggerDagRunOperator(
        task_id="trigger_silver_diff",
        trigger_dag_id="simz_dag_03_silver_diff",
        wait_for_completion=False,
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> transform >> [audit, gate]
    gate >> trigger_silver
    [audit, trigger_silver] >> end
