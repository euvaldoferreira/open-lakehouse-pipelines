"""
SIMZ DAG 04 - Gold: SQL Generator (Migration Sync + Restore Preserve)

Lê o Bronze (antiga + nova), refaz o diff por hash de conteúdo e produz:

  1. antiga_to_nova/{table}.sql
       SQL para sincronizar nova com antiga:
         • INSERT  — registros ausentes na nova (missing)
         • UPDATE  — registros com mesmo ID mas conteúdo diferente (divergent)
                     SET em TODAS as colunas não-PK → nova passa a ter o dado da antiga

  2. nova_only/{table}.sql
       SQL para preservar registros exclusivos da nova após um restore:
         • INSERT  — registros que existem só na nova e seriam apagados pelo restore

  3. field_diff/{table}.parquet
       Diff campo a campo dos registros divergent:
         colunas: pk(s), field, antiga_value, nova_value
       Permite auditar exatamente quais campos mudaram antes de aplicar o UPDATE.

Layout Gold:
  gold/simz/mysql_diff/{run_date}/antiga_to_nova/{table}.sql
      INSERT (missing) + UPDATE (divergent) para sincronizar nova com antiga

  gold/simz/mysql_diff/{run_date}/nova_preserve/{table}.sql
      Dois blocos distintos para preservar dados da nova após um restore:
        • INSERT  — registros novos (PK não existe na antiga) → seguros
        • UPDATE  — versão-nova de registros divergentes → aplicar
                    SOMENTE se preferir o dado da nova sobre o restaurado

  gold/simz/mysql_diff/{run_date}/field_diff/{table}.parquet
      Diff campo a campo dos divergent: pk(s), field, antiga_value, nova_value

  gold/simz/mysql_diff/{run_date}/run_summary.parquet

Agendamento: disparado automaticamente pelo Silver DAG (diário).
"""

from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

DATASET = "simz_mysql_migration_diff"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
}

DAG_ID = "simz_dag_04_gold_sql_generator"

from lakehouse_utils import (
    get_s3_client as _get_s3_client,
    write_pipeline_audit as _write_audit,
)


# ── Helpers de carregamento ───────────────────────────────────────────────────

def _list_tables(s3, source: str) -> list[str]:
    prefix = f"simz/mysql_diff/source={source}/"
    paginator = s3.get_paginator("list_objects_v2")
    tables = set()
    for page in paginator.paginate(Bucket="bronze", Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            part = cp["Prefix"].rstrip("/").split("/")[-1]
            if part.startswith("table="):
                tables.add(part[len("table="):])
    return sorted(tables)


def _load_bronze(s3, source: str, table: str):
    import io
    import pandas as pd
    obj = s3.get_object(Bucket="bronze",
                        Key=f"simz/mysql_diff/source={source}/table={table}/data.parquet")
    return pd.read_parquet(io.BytesIO(obj["Body"].read()))


def _load_metadata(s3, source: str, table: str) -> dict:
    import json
    try:
        obj = s3.get_object(Bucket="bronze",
                            Key=f"simz/mysql_diff/source={source}/table={table}/metadata.json")
        return json.loads(obj["Body"].read())
    except Exception:
        return {"primary_keys": []}


# ── Hash de conteúdo (idêntico ao Silver para consistência) ───────────────────

def _compute_hashes(df, cols: list[str]):
    import hashlib

    def _h(row):
        return hashlib.sha256(
            "|".join(f"{k}={v!r}" for k, v in sorted(row.items())).encode()
        ).hexdigest()

    return df[cols].apply(_h, axis=1)


# ── Formatação de valores para SQL ────────────────────────────────────────────

def _fmt(v) -> str:
    """Converte um valor Python para literal SQL seguro."""
    import math
    from datetime import date, datetime

    import pandas as pd

    if v is None:
        return "NULL"
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return "NULL"
    # pandas NaT
    if isinstance(v, type(pd.NaT)) or str(v) == "NaT":
        return "NULL"
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        # Evita notação científica para floats inteiros grandes
        if v == int(v) and abs(v) < 1e15:
            return str(int(v))
        return repr(v)
    if isinstance(v, (pd.Timestamp, datetime)):
        try:
            return f"'{v.strftime('%Y-%m-%d %H:%M:%S')}'"
        except Exception:
            return "NULL"
    if isinstance(v, date):
        return f"'{v.strftime('%Y-%m-%d')}'"
    if isinstance(v, (bytes, bytearray)):
        return f"0x{v.hex()}"
    # Qualquer outra coisa vira string com escape de aspas simples
    return "'" + str(v).replace("\\", "\\\\").replace("'", "''") + "'"


# ── Geradores de SQL ──────────────────────────────────────────────────────────

def _sql_insert(table: str, row, cols: list[str]) -> str:
    col_list = ", ".join(f"`{c}`" for c in cols)
    val_list = ", ".join(_fmt(row[c]) for c in cols)
    return f"INSERT IGNORE INTO `{table}` ({col_list}) VALUES ({val_list});"


def _sql_update(table: str, row, pks: list[str], data_cols: list[str]) -> str:
    set_cols   = [c for c in data_cols if c not in pks]
    set_clause = ", ".join(f"`{c}`={_fmt(row[c])}" for c in set_cols)
    where      = " AND ".join(f"`{pk}`={_fmt(row[pk])}" for pk in pks)
    return f"UPDATE `{table}` SET {set_clause} WHERE {where};"


def _sql_header(table: str, direction: str, missing: int, divergent: int,
                nova_only: int, run_date: str) -> str:
    lines = [
        "-- " + "=" * 68,
        f"-- SIMZ MySQL Migration — {direction}",
        f"-- Tabela   : {table}",
        f"-- Gerado em: {run_date}",
    ]
    if direction == "antiga → nova":
        lines += [
            f"-- INSERT (missing)  : {missing:,} registros ausentes na nova",
            f"-- UPDATE (divergent): {divergent:,} registros com conteúdo diferente",
        ]
    else:
        lines += [
            f"-- INSERT (nova-only): {nova_only:,} registros criados na nova após migração",
            "--   → reaplicar após restore da antiga para não perder esses dados",
        ]
    lines += ["-- " + "=" * 68, ""]
    return "\n".join(lines)


# ── Diff campo a campo (divergent) ───────────────────────────────────────────

def _field_diff(df_div_antiga, df_nova, pks: list[str], data_cols: list[str]):
    """
    Para cada registro divergent (mesmo PK, hash diferente), compara campo a campo.
    Retorna DataFrame com: pk(s), field, antiga_value, nova_value.
    """
    import pandas as pd

    non_pk = [c for c in data_cols if c not in pks]
    if not non_pk or df_div_antiga.empty:
        return pd.DataFrame()

    df_merged = df_div_antiga[data_cols].merge(
        df_nova[data_cols], on=pks, suffixes=("_antiga", "_nova")
    )

    records = []
    for col in non_pk:
        col_a, col_n = f"{col}_antiga", f"{col}_nova"
        if col_a not in df_merged.columns:
            continue
        changed = df_merged[col_a].astype(str) != df_merged[col_n].astype(str)
        if not changed.any():
            continue
        sub = df_merged.loc[changed, pks + [col_a, col_n]].copy()
        sub.rename(columns={col_a: "antiga_value", col_n: "nova_value"}, inplace=True)
        sub["field"] = col
        # Reordena para leitura
        sub = sub[pks + ["field", "antiga_value", "nova_value"]]
        records.append(sub)

    return pd.concat(records, ignore_index=True) if records else pd.DataFrame()


# ── Tarefa principal ──────────────────────────────────────────────────────────

def generate_sql(**context) -> None:
    import io

    import pandas as pd

    s3       = _get_s3_client()
    run_date = context["ds"]

    tables_a = set(_list_tables(s3, "antiga"))
    tables_n = set(_list_tables(s3, "nova"))
    common   = sorted(tables_a & tables_n)

    summary_rows    = []
    total_inserts   = 0
    total_updates   = 0
    total_nova_only = 0
    tables_with_sql = 0

    for table in common:
        meta      = _load_metadata(s3, "antiga", table)
        pks       = meta.get("primary_keys", [])
        df_a      = _load_bronze(s3, "antiga", table)
        df_n      = _load_bronze(s3, "nova",   table)

        data_cols_a = [c for c in df_a.columns if not c.startswith("_")]
        data_cols_n = [c for c in df_n.columns if not c.startswith("_")]

        df_a["_h"] = _compute_hashes(df_a, data_cols_a)
        df_n["_h"] = _compute_hashes(df_n, data_cols_n)

        hashes_nova   = set(df_n["_h"])
        hashes_antiga = set(df_a["_h"])

        # ── Diff antiga → nova ────────────────────────────────────────────
        df_gap = df_a[~df_a["_h"].isin(hashes_nova)].copy()

        missing_count   = 0
        divergent_count = 0
        df_missing   = pd.DataFrame()
        df_divergent = pd.DataFrame()

        if not df_gap.empty and pks and all(p in data_cols_a and p in data_cols_n for p in pks):
            pk_set_nova = set(map(tuple, df_n[pks].values.tolist()))

            def _cat(row):
                return "missing" if tuple(row[p] for p in pks) not in pk_set_nova else "divergent"

            df_gap["_diff_type"] = df_gap.apply(_cat, axis=1)
            df_missing   = df_gap[df_gap["_diff_type"] == "missing"]
            df_divergent = df_gap[df_gap["_diff_type"] == "divergent"]
        else:
            df_gap["_diff_type"] = "missing"
            df_missing = df_gap

        missing_count   = len(df_missing)
        divergent_count = len(df_divergent)

        # ── Nova: separa registros novos (PK ausente na antiga) dos divergentes ──
        # Após restore da antiga, nova perde:
        #   • nova_new       : registros cujo PK não existe na antiga → INSERT
        #   • nova_div_version: versão nova de registros divergentes (mesmo PK,
        #                        conteúdo diferente) → UPDATE (se quiser manter
        #                        o dado da nova sobre o dado restaurado da antiga)
        df_nova_diff = df_n[~df_n["_h"].isin(hashes_antiga)].copy()
        if not df_nova_diff.empty and pks and all(p in data_cols_n for p in pks):
            pk_set_antiga = set(map(tuple, df_a[pks].values.tolist()))

            def _nova_cat(row):
                return "new" if tuple(row[p] for p in pks) not in pk_set_antiga else "div_version"

            df_nova_diff["_nova_type"] = df_nova_diff.apply(_nova_cat, axis=1)
        else:
            df_nova_diff["_nova_type"] = "new"

        df_nova_new = df_nova_diff[df_nova_diff["_nova_type"] == "new"]
        df_nova_div = df_nova_diff[df_nova_diff["_nova_type"] == "div_version"]
        nova_new_count = len(df_nova_new)
        nova_div_count = len(df_nova_div)
        nova_only_count = nova_new_count + nova_div_count

        if missing_count == 0 and divergent_count == 0 and nova_only_count == 0:
            print(f"[ OK] {table} — sem diferenças")
            summary_rows.append({"table": table, "missing": 0, "divergent": 0,
                                  "nova_new": 0, "nova_div_version": 0})
            continue

        tables_with_sql += 1
        total_inserts   += missing_count
        total_updates   += divergent_count
        total_nova_only += nova_only_count

        # ── Gera SQL antiga → nova ────────────────────────────────────────
        sql_lines = [_sql_header(table, "antiga → nova",
                                 missing_count, divergent_count, 0, run_date)]

        if missing_count > 0:
            sql_lines.append(f"-- INSERT: {missing_count:,} registros ausentes na nova")
            for _, row in df_missing.iterrows():
                sql_lines.append(_sql_insert(table, row, data_cols_a))
            sql_lines.append("")

        if divergent_count > 0:
            sql_lines.append(f"-- UPDATE: {divergent_count:,} registros com conteúdo diferente")
            sql_lines.append("-- ATENÇÃO: sobrescreve o dado da nova com o da antiga.")
            sql_lines.append("--          Revise o field_diff antes de executar.")
            for _, row in df_divergent.iterrows():
                sql_lines.append(_sql_update(table, row, pks, data_cols_a))
            sql_lines.append("")

        s3.put_object(
            Bucket="gold",
            Key=f"simz/mysql_diff/{run_date}/antiga_to_nova/{table}.sql",
            Body="\n".join(sql_lines).encode("utf-8"),
            ContentType="text/plain; charset=utf-8",
        )

        # ── Gera SQL para preservar dados da nova após restore ────────────
        nova_restore_lines = []

        if nova_new_count > 0:
            hdr = _sql_header(table, "nova → restaurar", 0, 0, nova_new_count, run_date)
            nova_restore_lines += [hdr,
                f"-- INSERT: {nova_new_count:,} registros novos (PK inexistente na antiga)",
                "-- Reaplicar após restore sem risco de conflito de PK."]
            for _, row in df_nova_new.iterrows():
                nova_restore_lines.append(_sql_insert(table, row, data_cols_n))
            nova_restore_lines.append("")

        if nova_div_count > 0:
            nova_restore_lines += [
                f"-- UPDATE: {nova_div_count:,} versão-nova de registros divergentes",
                "-- Após restore, a antiga sobrescreve esses registros.",
                "-- Aplique estes UPDATEs SOMENTE se preferir manter o dado da nova.",
                "-- Revise o field_diff para decidir registro a registro."]
            for _, row in df_nova_div.iterrows():
                nova_restore_lines.append(_sql_update(table, row, pks, data_cols_n))
            nova_restore_lines.append("")

        if nova_restore_lines:
            s3.put_object(
                Bucket="gold",
                Key=f"simz/mysql_diff/{run_date}/nova_preserve/{table}.sql",
                Body="\n".join(nova_restore_lines).encode("utf-8"),
                ContentType="text/plain; charset=utf-8",
            )

        # ── Field diff (campo a campo) ────────────────────────────────────
        if divergent_count > 0:
            df_fd = _field_diff(df_divergent, df_n, pks, data_cols_a)
            if not df_fd.empty:
                buf = io.BytesIO()
                df_fd.to_parquet(buf, index=False, engine="pyarrow",
                                 coerce_timestamps="us", allow_truncated_timestamps=True)
                buf.seek(0)
                s3.put_object(
                    Bucket="gold",
                    Key=f"simz/mysql_diff/{run_date}/field_diff/{table}.parquet",
                    Body=buf.getvalue(),
                    ContentType="application/octet-stream",
                )
                fields_changed = df_fd["field"].nunique()
                print(
                    f"[SQL] {table}: INSERT={missing_count:,}  "
                    f"UPDATE={divergent_count:,} ({fields_changed} campos)  "
                    f"nova_new={nova_new_count:,}  nova_div_version={nova_div_count:,}"
                )
            else:
                print(f"[SQL] {table}: INSERT={missing_count:,}  UPDATE={divergent_count:,}  "
                      f"nova_new={nova_new_count:,}  nova_div_version={nova_div_count:,}")
        else:
            print(f"[SQL] {table}: INSERT={missing_count:,}  "
                  f"nova_new={nova_new_count:,}  nova_div_version={nova_div_count:,}")

        summary_rows.append({
            "table":            table,
            "missing":          missing_count,
            "divergent":        divergent_count,
            "nova_new":         nova_new_count,
            "nova_div_version": nova_div_count,
        })

    # ── Resumo salvo em Gold ──────────────────────────────────────────────────
    df_sum = pd.DataFrame(summary_rows)
    buf = io.BytesIO()
    df_sum.to_parquet(buf, index=False, engine="pyarrow")
    buf.seek(0)
    s3.put_object(
        Bucket="gold",
        Key=f"simz/mysql_diff/{run_date}/run_summary.parquet",
        Body=buf.getvalue(),
        ContentType="application/octet-stream",
    )

    # ── Relatório nos logs ────────────────────────────────────────────────────
    print("\n" + "=" * 72)
    print(f"GOLD — SQL Generator  |  {run_date}")
    print("=" * 72)
    print(f"\nTabelas com SQL gerado : {tables_with_sql}")
    print(f"  INSERTs (missing)    : {total_inserts:,}")
    print(f"  UPDATEs (divergent)  : {total_updates:,}")
    print(f"  Nova-only (restore)  : {total_nova_only:,}")
    print(f"\nArquivos em Gold (MinIO):")
    print(f"  gold/simz/mysql_diff/{run_date}/antiga_to_nova/<tabela>.sql  ← aplicar na nova")
    print(f"  gold/simz/mysql_diff/{run_date}/nova_preserve/<tabela>.sql  ← reaplicar após restore")
    print(f"  gold/simz/mysql_diff/{run_date}/field_diff/<tabela>.parquet ← auditoria campo a campo")
    print(f"  gold/simz/mysql_diff/{run_date}/run_summary.parquet")

    context["task_instance"].xcom_push(key="tables_with_sql", value=tables_with_sql)
    context["task_instance"].xcom_push(key="total_inserts",   value=total_inserts)
    context["task_instance"].xcom_push(key="total_updates",   value=total_updates)
    context["task_instance"].xcom_push(key="total_nova_only", value=total_nova_only)


def write_pipeline_audit(**context) -> None:
    inserts   = context["task_instance"].xcom_pull(task_ids="generate_sql", key="total_inserts")   or 0
    updates   = context["task_instance"].xcom_pull(task_ids="generate_sql", key="total_updates")   or 0
    nova_only = context["task_instance"].xcom_pull(task_ids="generate_sql", key="total_nova_only") or 0
    _write_audit(
        dag_id=context["dag"].dag_id,
        run_id=context["run_id"],
        layer="gold",
        status="success",
        row_count=inserts + updates,
        notes=(
            f"dataset={DATASET} "
            f"inserts={inserts} updates={updates} nova_only={nova_only}"
        ),
    )


with DAG(
    dag_id=DAG_ID,
    description="[SIMZ] Gold — gera SQL de sync (INSERT/UPDATE) e preserve (nova-only) com diff campo a campo",
    default_args=DEFAULT_ARGS,
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["simz", "mysql", "migration", "diff", "gold", "sql", "sync"],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    gen = PythonOperator(
        task_id="generate_sql",
        python_callable=generate_sql,
    )

    audit = PythonOperator(
        task_id="write_pipeline_audit",
        python_callable=write_pipeline_audit,
        trigger_rule="all_done",
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> gen >> audit >> end
