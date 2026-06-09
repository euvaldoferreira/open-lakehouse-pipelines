"""
SIMZ DAG 01 - Raw Ingestion (MySQL Migration Diff)

Extrai TODAS as tabelas de duas instâncias MySQL (base antiga e base nova) e
salva cada tabela como Parquet no bucket RAW do MinIO, junto com um JSON de
metadados (PKs, colunas, contagem de linhas).

Fontes:
  - antiga : simz2019.mysql.dbaas.com.br / simz2019    (parou sexta-feira)
  - nova   : simz2019_2.mysql.dbaas.com.br / simz2019_2 (recebe dados desde sexta)

Credenciais: variáveis de ambiente AIRFLOW_CONN_MYSQL_SIMZ2019_ANTIGA e
             AIRFLOW_CONN_MYSQL_SIMZ2019_NOVA (ver .env.template).

Estratégia de leitura: SELECT * com chunksize=50_000 para evitar OOM em
tabelas grandes.  O checkpoint armazena (source, table) → row_count para
que re-execuções sejam idempotentes.

Layout RAW:
  raw/simz/mysql_diff/source={antiga|nova}/table={nome}/data.parquet
  raw/simz/mysql_diff/source={antiga|nova}/table={nome}/metadata.json
"""

from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago

DATASET = "simz_mysql_migration_diff"
SOURCES = {
    "antiga": "mysql_simz2019_antiga",
    "nova": "mysql_simz2019_nova",
}
CHUNK_SIZE = 50_000

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

DAG_ID = "simz_dag_01_raw_ingestion"

from lakehouse_utils import (
    get_s3_client as _get_s3_client,
)
from lakehouse_utils import (
    set_checkpoint_date as _set_checkpoint_date,
)
from lakehouse_utils import (
    write_pipeline_audit as _write_audit,
)


def _get_tables(engine, database: str) -> list[str]:
    import pandas as pd
    from sqlalchemy import text
    with engine.connect() as con:
        df = pd.read_sql(
            text("SELECT TABLE_NAME FROM information_schema.TABLES "
                 "WHERE TABLE_SCHEMA = :db AND TABLE_TYPE = 'BASE TABLE' "
                 "ORDER BY TABLE_NAME"),
            con, params={"db": database},
        )
    return df["TABLE_NAME"].tolist()


def _get_primary_keys(engine, database: str, table: str) -> list[str]:
    import pandas as pd
    from sqlalchemy import text
    with engine.connect() as con:
        df = pd.read_sql(
            text("SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
                 "WHERE TABLE_SCHEMA = :db AND TABLE_NAME = :tbl "
                 "AND CONSTRAINT_NAME = 'PRIMARY' "
                 "ORDER BY ORDINAL_POSITION"),
            con, params={"db": database, "tbl": table},
        )
    return df["COLUMN_NAME"].tolist()


def ingest_source(source_label: str, conn_id: str, **context) -> dict:
    import io
    import json

    import pandas as pd
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    from sqlalchemy import text

    hook = MySqlHook(mysql_conn_id=conn_id)
    database = hook.get_connection(conn_id).schema
    engine = hook.get_sqlalchemy_engine()
    s3 = _get_s3_client()

    tables = _get_tables(engine, database)
    print(f"[{source_label}] {len(tables)} tables found: {tables}")

    results = {}
    for table in tables:
        print(f"[{source_label}] Extracting table: {table}")
        try:
            with engine.connect() as con:
                chunks = pd.read_sql(
                    text(f"SELECT * FROM `{table}`"),
                    con,
                    chunksize=CHUNK_SIZE,
                )
                df = pd.concat(chunks, ignore_index=True)

            # Coerce datetime columns to microsecond precision (Spark/Parquet safe)
            for col in df.select_dtypes(include=["datetime64"]).columns:
                df[col] = df[col].astype("datetime64[us]")

            buf = io.BytesIO()
            df.to_parquet(buf, index=False, engine="pyarrow",
                          coerce_timestamps="us", allow_truncated_timestamps=True)
            buf.seek(0)

            parquet_key = f"simz/mysql_diff/source={source_label}/table={table}/data.parquet"
            s3.put_object(
                Bucket="raw",
                Key=parquet_key,
                Body=buf.getvalue(),
                ContentType="application/octet-stream",
                Metadata={"source": source_label, "table": table, "dataset": DATASET},
            )

            pks = _get_primary_keys(engine, database, table)
            metadata = {
                "source": source_label,
                "table": table,
                "database": database,
                "primary_keys": pks,
                "columns": list(df.columns),
                "row_count": len(df),
            }
            meta_key = f"simz/mysql_diff/source={source_label}/table={table}/metadata.json"
            s3.put_object(
                Bucket="raw",
                Key=meta_key,
                Body=json.dumps(metadata, ensure_ascii=False).encode(),
                ContentType="application/json",
            )

            _set_checkpoint_date(
                DATASET, DAG_ID, f"{source_label}/{table}",
                context["ds"], len(df),
            )
            results[table] = len(df)
            print(f"[{source_label}] {table}: {len(df):,} rows → uploaded")

        except Exception as exc:
            print(f"[{source_label}] {table}: FAILED — {exc}")
            raise

    engine.dispose()
    return results


def ingest_antiga(**context) -> None:
    results = ingest_source("antiga", SOURCES["antiga"], **context)
    context["task_instance"].xcom_push(key="tables", value=list(results.keys()))
    context["task_instance"].xcom_push(key="row_counts", value=results)
    print(f"[antiga] Ingestion complete: {len(results)} tables")


def ingest_nova(**context) -> None:
    results = ingest_source("nova", SOURCES["nova"], **context)
    context["task_instance"].xcom_push(key="tables", value=list(results.keys()))
    context["task_instance"].xcom_push(key="row_counts", value=results)
    print(f"[nova] Ingestion complete: {len(results)} tables")


def _gate_trigger(**context) -> bool:
    if not context["dag_run"].conf.get("trigger_next", True):
        return False
    antiga_tables = context["task_instance"].xcom_pull(
        task_ids="ingest_antiga", key="tables") or []
    nova_tables = context["task_instance"].xcom_pull(
        task_ids="ingest_nova", key="tables") or []
    return bool(antiga_tables or nova_tables)


def write_pipeline_audit(**context) -> None:
    antiga_counts = context["task_instance"].xcom_pull(
        task_ids="ingest_antiga", key="row_counts") or {}
    nova_counts = context["task_instance"].xcom_pull(
        task_ids="ingest_nova", key="row_counts") or {}
    total = sum(antiga_counts.values()) + sum(nova_counts.values())
    _write_audit(
        dag_id=context["dag"].dag_id,
        run_id=context["run_id"],
        layer="raw",
        status="success" if (antiga_counts or nova_counts) else "skipped",
        row_count=total,
        notes=(
            f"dataset={DATASET} "
            f"antiga_tables={len(antiga_counts)} nova_tables={len(nova_counts)}"
        ),
    )


with DAG(
    dag_id=DAG_ID,
    description="[SIMZ] Extrai todas as tabelas MySQL (antiga e nova) para RAW — análise de gap pós-migração",
    default_args=DEFAULT_ARGS,
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["simz", "mysql", "migration", "diff", "raw"],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    task_antiga = PythonOperator(
        task_id="ingest_antiga",
        python_callable=ingest_antiga,
    )

    task_nova = PythonOperator(
        task_id="ingest_nova",
        python_callable=ingest_nova,
    )

    audit = PythonOperator(
        task_id="write_pipeline_audit",
        python_callable=write_pipeline_audit,
        trigger_rule="all_done",
    )

    gate = ShortCircuitOperator(
        task_id="gate_trigger",
        python_callable=_gate_trigger,
        trigger_rule="all_success",
    )

    trigger_bronze = TriggerDagRunOperator(
        task_id="trigger_bronze_transform",
        trigger_dag_id="simz_dag_02_bronze_transform",
        wait_for_completion=False,
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> [task_antiga, task_nova] >> audit
    start >> [task_antiga, task_nova] >> gate
    gate >> trigger_bronze
    [audit, trigger_bronze] >> end
