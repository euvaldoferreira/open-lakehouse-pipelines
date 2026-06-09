"""
SIMZ DAG 03 - Silver Diff (MySQL Migration Gap Analysis)

Compara as duas bases MySQL (antiga vs nova) para identificar:
  1. Tabelas presentes apenas na base antiga (não migradas)
  2. Tabelas presentes apenas na base nova (criadas após migração)
  3. Para cada tabela comum: conteúdo que existe na antiga mas não na nova

Estratégia de comparação:
  Hash SHA-256 de todas as colunas de dados por linha é o método PRIMÁRIO.
  A PK (auto-increment) NÃO é usada como critério de igualdade — pois após
  a migração os dois bancos geraram IDs independentes, causando colisões onde
  o mesmo ID aponta para registros completamente diferentes em cada base.

  Após encontrar as linhas cujo conteúdo (hash) não existe na nova, a PK é
  usada apenas para CATEGORIZAR o tipo de discrepância:
    • missing   — PK não existe na nova (registro simplesmente não foi migrado)
    • divergent — PK existe na nova mas aponta para outro conteúdo (colisão
                  de auto-increment: mesmo ID, registros diferentes)

Saídas no Silver:
  silver/simz/mysql_diff/tables_summary.parquet
      Uma linha por tabela: contagens, gap_count, missing_count, divergent_count.

  silver/simz/mysql_diff/gap_rows/{table}/data.parquet
      Linhas da antiga cujo conteúdo não existe na nova, com colunas:
        _diff_type  : "missing" | "divergent"
        _row_hash   : hash SHA-256 da linha
"""

from __future__ import annotations

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago

DATASET = "simz_mysql_migration_diff"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
}

DAG_ID = "simz_dag_03_silver_diff"

from lakehouse_utils import (
    get_s3_client as _get_s3_client,
)
from lakehouse_utils import (
    write_pipeline_audit as _write_audit,
)


def _list_tables_bronze(s3, source: str) -> list[str]:
    prefix = f"simz/mysql_diff/source={source}/"
    paginator = s3.get_paginator("list_objects_v2")
    tables = set()
    for page in paginator.paginate(Bucket="bronze", Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            part = cp["Prefix"].rstrip("/").split("/")[-1]
            if part.startswith("table="):
                tables.add(part[len("table="):])
    return sorted(tables)


def _load_table(s3, source: str, table: str):
    import io

    import pandas as pd
    key = f"simz/mysql_diff/source={source}/table={table}/data.parquet"
    obj = s3.get_object(Bucket="bronze", Key=key)
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


def _load_metadata(s3, source: str, table: str) -> dict:
    import json
    key = f"simz/mysql_diff/source={source}/table={table}/metadata.json"
    try:
        obj = s3.get_object(Bucket="bronze", Key=key)
        return json.loads(obj["Body"].read())
    except Exception:
        return {"primary_keys": [], "columns": []}


def _compute_hashes(df, data_cols: list[str]):
    """SHA-256 de todas as colunas de dados por linha. Retorna Series de hexdigest."""
    import hashlib

    def _hash_row(row):
        # sorted(items()) garante ordem determinística independente do DataFrame
        parts = "|".join(f"{k}={v!r}" for k, v in sorted(row.items()))
        return hashlib.sha256(parts.encode()).hexdigest()

    return df[data_cols].apply(_hash_row, axis=1)


def _save_parquet(s3, bucket: str, key: str, df) -> None:
    import io
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow",
                  coerce_timestamps="us", allow_truncated_timestamps=True)
    buf.seek(0)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue(),
                  ContentType="application/octet-stream")


def _diff_table(df_a, df_n, pks: list[str], data_cols_a: list[str], data_cols_n: list[str]):
    """
    Compara duas tabelas usando hash de conteúdo como critério primário.

    Retorna (df_gap, gap_count, missing_count, divergent_count) onde df_gap
    contém as linhas da antiga cujo conteúdo não existe na nova, com
    _diff_type indicando o motivo.
    """
    # Hashes de todas as linhas de cada base (colunas de dados apenas)
    df_a = df_a.copy()
    df_n = df_n.copy()
    df_a["_row_hash"] = _compute_hashes(df_a, data_cols_a)
    df_n["_row_hash"] = _compute_hashes(df_n, data_cols_n)

    hashes_nova = set(df_n["_row_hash"])

    # Linhas da antiga cujo conteúdo NÃO existe na nova (independente da PK)
    df_gap = df_a[~df_a["_row_hash"].isin(hashes_nova)].copy()

    if df_gap.empty:
        return df_gap, 0, 0, 0

    gap_count = len(df_gap)

    if pks and all(pk in data_cols_a and pk in data_cols_n for pk in pks):
        # Categoriza: a PK da linha "faltante" existe na nova?
        pk_set_nova = set(map(tuple, df_n[pks].values.tolist()))

        def _categorize(row):
            pk = tuple(row[pk] for pk in pks)
            return "missing" if pk not in pk_set_nova else "divergent"

        df_gap["_diff_type"] = df_gap.apply(_categorize, axis=1)
    else:
        df_gap["_diff_type"] = "missing"

    missing_count   = int((df_gap["_diff_type"] == "missing").sum())
    divergent_count = int((df_gap["_diff_type"] == "divergent").sum())
    return df_gap, gap_count, missing_count, divergent_count


def compute_diff(**context) -> None:
    import pandas as pd

    s3 = _get_s3_client()

    tables_antiga = set(_list_tables_bronze(s3, "antiga"))
    tables_nova   = set(_list_tables_bronze(s3, "nova"))
    all_tables    = tables_antiga | tables_nova

    print(f"Tabelas na base antiga : {len(tables_antiga)}")
    print(f"Tabelas na base nova   : {len(tables_nova)}")
    print(f"Total de tabelas únicas: {len(all_tables)}")

    summary_rows   = []
    total_gap      = 0
    total_missing  = 0
    total_divergent = 0

    for table in sorted(all_tables):
        only_in_antiga = table in tables_antiga and table not in tables_nova
        only_in_nova   = table not in tables_antiga and table in tables_nova

        antiga_count = nova_count = gap_count = missing_count = divergent_count = 0

        if only_in_antiga:
            df_a = _load_table(s3, "antiga", table)
            antiga_count = gap_count = missing_count = len(df_a)
            df_out = df_a.drop(columns=["_source", "_table", "_ingested_at"], errors="ignore").copy()
            df_out["_diff_type"] = "missing"
            df_out["_row_hash"]  = "n/a"
            _save_parquet(s3, "silver",
                          f"simz/mysql_diff/gap_rows/{table}/data.parquet", df_out)
            print(f"[ONLY_ANTIGA] {table}: {antiga_count:,} linhas — tabela ausente na nova")

        elif only_in_nova:
            df_n = _load_table(s3, "nova", table)
            nova_count = len(df_n)
            print(f"[ONLY_NOVA  ] {table}: {nova_count:,} linhas — tabela nova (pós-migração)")

        else:  # in_both
            meta       = _load_metadata(s3, "antiga", table)
            pks        = meta.get("primary_keys", [])
            df_a       = _load_table(s3, "antiga", table)
            df_n       = _load_table(s3, "nova",   table)
            antiga_count = len(df_a)
            nova_count   = len(df_n)

            data_cols_a = [c for c in df_a.columns if not c.startswith("_")]
            data_cols_n = [c for c in df_n.columns if not c.startswith("_")]

            df_gap, gap_count, missing_count, divergent_count = _diff_table(
                df_a, df_n, pks, data_cols_a, data_cols_n
            )

            if gap_count > 0:
                df_out = df_gap.drop(
                    columns=["_source", "_table", "_ingested_at"], errors="ignore"
                )
                _save_parquet(s3, "silver",
                              f"simz/mysql_diff/gap_rows/{table}/data.parquet", df_out)

            total_gap       += gap_count
            total_missing   += missing_count
            total_divergent += divergent_count

            if gap_count > 0:
                print(
                    f"[GAP] {table}: antiga={antiga_count:,} nova={nova_count:,} "
                    f"gap={gap_count:,} "
                    f"(missing={missing_count:,} divergent={divergent_count:,})"
                )
            else:
                extra = nova_count - antiga_count
                suffix = f" (nova tem +{extra:,} novos)" if extra > 0 else ""
                print(f"[ OK] {table}: antiga={antiga_count:,} nova={nova_count:,}{suffix}")

        summary_rows.append({
            "table_name":       table,
            "only_in_antiga":   only_in_antiga,
            "only_in_nova":     only_in_nova,
            "antiga_row_count": antiga_count,
            "nova_row_count":   nova_count,
            "gap_row_count":    gap_count,
            "missing_count":    missing_count,   # PK ausente na nova
            "divergent_count":  divergent_count, # PK na nova, conteúdo diferente (colisão auto-inc)
        })

    df_summary = pd.DataFrame(summary_rows)
    _save_parquet(s3, "silver", "simz/mysql_diff/tables_summary.parquet", df_summary)

    # ── Relatório final ──────────────────────────────────────────────────────
    print("\n" + "=" * 74)
    print("RELATÓRIO DE GAP — SIMZ MySQL Migration Diff  (comparação por hash)")
    print("=" * 74)

    only_antiga = df_summary[df_summary["only_in_antiga"]]
    only_nova   = df_summary[df_summary["only_in_nova"]]
    with_gap    = df_summary[
        ~df_summary["only_in_antiga"] & ~df_summary["only_in_nova"]
        & (df_summary["gap_row_count"] > 0)
    ]
    ok_tables   = df_summary[
        ~df_summary["only_in_antiga"] & ~df_summary["only_in_nova"]
        & (df_summary["gap_row_count"] == 0)
    ]

    print(f"\n[1] Tabelas APENAS na antiga ({len(only_antiga)}) — precisam ser recriadas na nova:")
    for _, r in only_antiga.iterrows():
        print(f"    • {r['table_name']} ({r['antiga_row_count']:,} linhas)")

    print(f"\n[2] Tabelas APENAS na nova ({len(only_nova)}) — criadas após a migração:")
    for _, r in only_nova.iterrows():
        print(f"    • {r['table_name']} ({r['nova_row_count']:,} linhas)")

    print(f"\n[3] Tabelas com GAP de conteúdo ({len(with_gap)}):")
    print(f"    {'Tabela':<35} {'antiga':>8} {'nova':>8}  {'gap':>6}  {'missing':>8}  {'divergent':>10}")
    print(f"    {'-'*35} {'-'*8} {'-'*8}  {'-'*6}  {'-'*8}  {'-'*10}")
    for _, r in with_gap.sort_values("gap_row_count", ascending=False).iterrows():
        print(
            f"    {r['table_name']:<35} {r['antiga_row_count']:>8,} {r['nova_row_count']:>8,}"
            f"  {r['gap_row_count']:>6,}  {r['missing_count']:>8,}  {r['divergent_count']:>10,}"
        )

    print(f"\n[4] Tabelas sem gap ({len(ok_tables)}) — conteúdo idêntico entre as bases:")
    for _, r in ok_tables.iterrows():
        print(f"    • {r['table_name']} ({r['antiga_row_count']:,} linhas)")

    print(f"\n{'─'*74}")
    print(f"  Total de linhas com gap : {total_gap:,}")
    print(f"    → missing   (PK ausente na nova)          : {total_missing:,}")
    print(f"    → divergent (PK existe, conteúdo diferente): {total_divergent:,}")
    print(f"{'─'*74}")
    print("Detalhes: silver/simz/mysql_diff/gap_rows/<tabela>/data.parquet")
    print("Resumo  : silver/simz/mysql_diff/tables_summary.parquet")

    context["task_instance"].xcom_push(key="gap_tables",      value=len(with_gap) + len(only_antiga))
    context["task_instance"].xcom_push(key="total_gap_rows",  value=total_gap)
    context["task_instance"].xcom_push(key="total_missing",   value=total_missing)
    context["task_instance"].xcom_push(key="total_divergent", value=total_divergent)


def write_pipeline_audit(**context) -> None:
    gap_tables     = context["task_instance"].xcom_pull(task_ids="compute_diff", key="gap_tables")     or 0
    total_gap_rows = context["task_instance"].xcom_pull(task_ids="compute_diff", key="total_gap_rows") or 0
    total_missing  = context["task_instance"].xcom_pull(task_ids="compute_diff", key="total_missing")  or 0
    total_divergent= context["task_instance"].xcom_pull(task_ids="compute_diff", key="total_divergent")or 0
    _write_audit(
        dag_id=context["dag"].dag_id,
        run_id=context["run_id"],
        layer="silver",
        status="success",
        row_count=total_gap_rows,
        notes=(
            f"dataset={DATASET} gap_tables={gap_tables} "
            f"gap_rows={total_gap_rows} missing={total_missing} divergent={total_divergent}"
        ),
    )


with DAG(
    dag_id=DAG_ID,
    description="[SIMZ] Silver — gap analysis por hash de conteúdo (missing + divergent)",
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["simz", "mysql", "migration", "diff", "silver", "gap", "hash"],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    diff = PythonOperator(
        task_id="compute_diff",
        python_callable=compute_diff,
    )

    audit = PythonOperator(
        task_id="write_pipeline_audit",
        python_callable=write_pipeline_audit,
        trigger_rule="all_done",
    )

    trigger_gold = TriggerDagRunOperator(
        task_id="trigger_gold_sql_generator",
        trigger_dag_id="simz_dag_04_gold_sql_generator",
        wait_for_completion=False,
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> diff >> [audit, trigger_gold]
    [audit, trigger_gold] >> end
