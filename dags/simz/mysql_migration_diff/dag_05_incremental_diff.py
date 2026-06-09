"""
SIMZ DAG 05 - Incremental Diff (30 minutos — watermark por ID)

CDC real não está disponível: servidor MySQL DBAaS tem log_bin=OFF e o
usuário não possui privilégios REPLICATION_CLIENT/SLAVE.

Alternativa eficiente: watermark incremental por primary key (auto-increment).

Estratégia
──────────
• Armazena o max(PK) visto na última execução por (tabela, fonte) em
  gold/simz/mysql_diff/watermarks.json
• A cada 30 minutos busca SOMENTE rows com PK > watermark de cada fonte
• Para as novas rows da antiga: verifica se a PK existe na nova (point lookup)
  → missing   : PK inexistente na nova
  → divergent : PK existe mas hash diferente (mesmo ID, dado diferente)
  → same      : hash idêntico (já sincronizado — raro em 30 min)
• Para as novas rows da nova: verifica se a PK existe na antiga
  → nova_new  : PK inexistente na antiga (novo registro pós-migração)
  → nova_div  : PK existe na antiga com dado diferente

Primeira execução
──────────────────
Sem watermarks → inicializa com max(PK) atual de cada tabela/fonte e não
produz SQL. Isso evita reprocessar todo o histórico (já feito pelos DAGs 01-04).

Limitação conhecida
────────────────────
Não detecta UPDATES em rows cujos PKs já foram vistos (abaixo do watermark).
Para isso, o scan diário completo (DAGs 01-04) continua rodando em paralelo.

Saídas Gold (por execução):
  gold/simz/mysql_diff/incremental/{run_ts}/antiga_to_nova/{table}.sql
  gold/simz/mysql_diff/incremental/{run_ts}/nova_preserve/{table}.sql
  gold/simz/mysql_diff/incremental/{run_ts}/summary.json
  gold/simz/mysql_diff/watermarks.json   ← atualizado a cada run
"""

from __future__ import annotations

from datetime import timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

DATASET  = "simz_mysql_migration_diff"
CONN_IDS = {"antiga": "mysql_simz2019_antiga", "nova": "mysql_simz2019_nova"}
WATERMARK_KEY = "simz/mysql_diff/watermarks.json"

# Tabelas com PK composta — ignoradas no incremental (Doc_Obras: 0 rows)
SKIP_TABLES = {"Doc_Obras"}

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

DAG_ID = "simz_dag_05_incremental_diff"

from lakehouse_utils import (
    get_s3_client as _get_s3_client,
    write_pipeline_audit as _write_audit,
)


# ── Watermarks (persistidos no Gold MinIO) ────────────────────────────────────

def _load_watermarks(s3) -> dict:
    try:
        import json
        obj = s3.get_object(Bucket="gold", Key=WATERMARK_KEY)
        return json.loads(obj["Body"].read())
    except Exception:
        return {}


def _save_watermarks(s3, wm: dict) -> None:
    import json
    s3.put_object(
        Bucket="gold", Key=WATERMARK_KEY,
        Body=json.dumps(wm, indent=2, default=str).encode(),
        ContentType="application/json",
    )


# ── Conexões MySQL via Airflow Hooks ──────────────────────────────────────────

def _get_engine(conn_id: str):
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    return MySqlHook(mysql_conn_id=conn_id).get_sqlalchemy_engine()


def _get_db(conn_id: str) -> str:
    from airflow.providers.mysql.hooks.mysql import MySqlHook
    return MySqlHook(mysql_conn_id=conn_id).get_connection(conn_id).schema


# ── Queries MySQL ─────────────────────────────────────────────────────────────

def _list_tables(engine, db: str) -> list[str]:
    import pandas as pd
    from sqlalchemy import text
    with engine.connect() as con:
        df = pd.read_sql(
            text("SELECT TABLE_NAME FROM information_schema.TABLES "
                 "WHERE TABLE_SCHEMA=:db AND TABLE_TYPE='BASE TABLE' ORDER BY TABLE_NAME"),
            con, params={"db": db},
        )
    return [t for t in df["TABLE_NAME"].tolist() if t not in SKIP_TABLES]


def _get_single_pk(engine, db: str, table: str) -> str | None:
    """Retorna o nome da coluna PK se for simples; None se composta."""
    import pandas as pd
    from sqlalchemy import text
    with engine.connect() as con:
        df = pd.read_sql(
            text("SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
                 "WHERE TABLE_SCHEMA=:db AND TABLE_NAME=:tbl "
                 "AND CONSTRAINT_NAME='PRIMARY' ORDER BY ORDINAL_POSITION"),
            con, params={"db": db, "tbl": table},
        )
    pks = df["COLUMN_NAME"].tolist()
    return pks[0] if len(pks) == 1 else None


def _get_max_pk(engine, table: str, pk_col: str) -> int:
    from sqlalchemy import text
    with engine.connect() as con:
        row = con.execute(text(f"SELECT COALESCE(MAX(`{pk_col}`), 0) FROM `{table}`")).fetchone()
    return int(row[0])


def _fetch_new_rows(engine, table: str, pk_col: str, min_pk: int):
    """Rows com PK > min_pk, ordenadas por PK."""
    import pandas as pd
    from sqlalchemy import text
    with engine.connect() as con:
        df = pd.read_sql(
            text(f"SELECT * FROM `{table}` WHERE `{pk_col}` > :min ORDER BY `{pk_col}`"),
            con, params={"min": min_pk},
        )
    return df


def _fetch_rows_by_pks(engine, table: str, pk_col: str, pk_vals: list):
    """Point lookup: busca rows com PK IN (pk_vals)."""
    if not pk_vals:
        import pandas as pd
        return pd.DataFrame()
    import pandas as pd
    from sqlalchemy import text
    placeholders = ", ".join([f":v{i}" for i in range(len(pk_vals))])
    params = {f"v{i}": v for i, v in enumerate(pk_vals)}
    with engine.connect() as con:
        df = pd.read_sql(
            text(f"SELECT * FROM `{table}` WHERE `{pk_col}` IN ({placeholders})"),
            con, params=params,
        )
    return df


# ── Hash de conteúdo ──────────────────────────────────────────────────────────

def _row_hash(df, cols: list[str]):
    import hashlib

    def _h(row):
        return hashlib.sha256(
            "|".join(f"{k}={v!r}" for k, v in sorted(row.items())).encode()
        ).hexdigest()

    return df[cols].apply(_h, axis=1)


# ── Formatação SQL (mesma lógica do DAG 04) ───────────────────────────────────

def _fmt(v) -> str:
    import math
    from datetime import date, datetime
    import pandas as pd

    if v is None or (isinstance(v, float) and (math.isnan(v) or math.isinf(v))):
        return "NULL"
    if str(v) == "NaT":
        return "NULL"
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return str(int(v)) if v == int(v) and abs(v) < 1e15 else repr(v)
    if isinstance(v, (pd.Timestamp, datetime)):
        try:
            return f"'{v.strftime('%Y-%m-%d %H:%M:%S')}'"
        except Exception:
            return "NULL"
    if isinstance(v, date):
        return f"'{v.strftime('%Y-%m-%d')}'"
    if isinstance(v, (bytes, bytearray)):
        return f"0x{v.hex()}"
    return "'" + str(v).replace("\\", "\\\\").replace("'", "''") + "'"


def _sql_insert(table: str, row, cols: list[str]) -> str:
    return (
        f"INSERT IGNORE INTO `{table}` ({', '.join(f'`{c}`' for c in cols)}) "
        f"VALUES ({', '.join(_fmt(row[c]) for c in cols)});"
    )


def _sql_update(table: str, row, pk_col: str, data_cols: list[str]) -> str:
    set_cols = [c for c in data_cols if c != pk_col]
    sets     = ", ".join(f"`{c}`={_fmt(row[c])}" for c in set_cols)
    return f"UPDATE `{table}` SET {sets} WHERE `{pk_col}`={_fmt(row[pk_col])};"


# ── Tarefa principal ──────────────────────────────────────────────────────────

def run_incremental(**context) -> None:
    import io
    import json

    import pandas as pd

    s3       = _get_s3_client()
    run_ts   = context["ts_nodash"]          # ex: 20260608T143000
    run_date = context["ds"]

    wm = _load_watermarks(s3)
    initialized_tables: list[str] = []      # Tabelas inicializadas neste run
    new_wm = {k: dict(v) for k, v in wm.items()}  # cópia mutável

    engines = {src: _get_engine(cid) for src, cid in CONN_IDS.items()}
    dbs     = {src: _get_db(cid) for src, cid in CONN_IDS.items()}

    # Descobre tabelas comuns a ambas as fontes
    tables_a = set(_list_tables(engines["antiga"], dbs["antiga"]))
    tables_n = set(_list_tables(engines["nova"],   dbs["nova"]))
    common   = sorted(tables_a & tables_n)

    summary = []
    total_insert = total_update = total_nova_new = total_nova_div = 0

    for table in common:
        pk_col = _get_single_pk(engines["antiga"], dbs["antiga"], table)
        if pk_col is None:
            print(f"[SKIP] {table} — PK composta, ignorada no incremental")
            continue

        # ── Watermarks ────────────────────────────────────────────────────
        wm_a = wm.get(table, {}).get("antiga")
        wm_n = wm.get(table, {}).get("nova")

        # Primeira execução: inicializa watermark com max atual, sem gerar SQL
        if wm_a is None or wm_n is None:
            max_a = _get_max_pk(engines["antiga"], table, pk_col)
            max_n = _get_max_pk(engines["nova"],   table, pk_col)
            new_wm.setdefault(table, {})
            new_wm[table]["antiga"] = max_a
            new_wm[table]["nova"]   = max_n
            initialized_tables.append(table)
            print(f"[INIT] {table}: watermark_antiga={max_a:,}  watermark_nova={max_n:,}")
            continue

        # ── Busca novas rows ──────────────────────────────────────────────
        df_a_new = _fetch_new_rows(engines["antiga"], table, pk_col, wm_a)
        df_n_new = _fetch_new_rows(engines["nova"],   table, pk_col, wm_n)

        if df_a_new.empty and df_n_new.empty:
            print(f"[ --] {table}: sem novos registros")
            summary.append({"table": table, "status": "no_change",
                             "insert": 0, "update": 0, "nova_new": 0, "nova_div": 0})
            continue

        data_cols_a = [c for c in df_a_new.columns] if not df_a_new.empty else []
        data_cols_n = [c for c in df_n_new.columns] if not df_n_new.empty else []

        sql_a2n  = []   # antiga → nova
        sql_nov  = []   # nova preserve

        missing_count   = divergent_count = nova_new_count = nova_div_count = 0

        # ── Analisa novas rows da antiga ──────────────────────────────────
        if not df_a_new.empty:
            df_a_new["_h"] = _row_hash(df_a_new, data_cols_a)
            new_pks_a = df_a_new[pk_col].tolist()

            # Point lookup na nova para as PKs novas da antiga
            df_n_check = _fetch_rows_by_pks(engines["nova"], table, pk_col, new_pks_a)

            if not df_n_check.empty:
                data_cols_check = [c for c in df_n_check.columns]
                df_n_check["_h"] = _row_hash(df_n_check, data_cols_check)
                hashes_n_check   = set(df_n_check["_h"])
                pk_set_nova      = set(df_n_check[pk_col].tolist())
            else:
                hashes_n_check = set()
                pk_set_nova    = set()

            for _, row in df_a_new.iterrows():
                pk_val = row[pk_col]
                if row["_h"] in hashes_n_check:
                    continue  # idêntico na nova → OK
                if pk_val not in pk_set_nova:
                    # PK ausente na nova
                    sql_a2n.append(_sql_insert(table, row, data_cols_a))
                    missing_count += 1
                else:
                    # Mesmo PK, dado diferente (divergent)
                    sql_a2n.append(_sql_update(table, row, pk_col, data_cols_a))
                    divergent_count += 1

        # ── Analisa novas rows da nova ────────────────────────────────────
        if not df_n_new.empty:
            df_n_new["_h"] = _row_hash(df_n_new, data_cols_n)
            new_pks_n = df_n_new[pk_col].tolist()

            # Point lookup na antiga para as PKs novas da nova
            df_a_check = _fetch_rows_by_pks(engines["antiga"], table, pk_col, new_pks_n)
            if not df_a_check.empty:
                data_cols_acheck = [c for c in df_a_check.columns]
                df_a_check["_h"] = _row_hash(df_a_check, data_cols_acheck)
                hashes_a_check   = set(df_a_check["_h"])
                pk_set_antiga    = set(df_a_check[pk_col].tolist())
            else:
                hashes_a_check = set()
                pk_set_antiga  = set()

            for _, row in df_n_new.iterrows():
                pk_val = row[pk_col]
                if row["_h"] in hashes_a_check:
                    continue  # idêntico na antiga → OK
                if pk_val not in pk_set_antiga:
                    sql_nov.append(
                        f"-- nova_new (PK ausente na antiga)\n"
                        + _sql_insert(table, row, data_cols_n)
                    )
                    nova_new_count += 1
                else:
                    sql_nov.append(
                        f"-- nova_div (mesma PK, dado diferente — aplicar somente se preferir versão nova)\n"
                        + _sql_update(table, row, pk_col, data_cols_n)
                    )
                    nova_div_count += 1

        # ── Salva SQLs se houver diferenças ──────────────────────────────
        changed = missing_count + divergent_count + nova_new_count + nova_div_count

        if sql_a2n:
            header = (
                f"-- SIMZ Incremental | {run_ts} | {table} | antiga → nova\n"
                f"-- INSERT (missing)  : {missing_count:,}\n"
                f"-- UPDATE (divergent): {divergent_count:,}\n\n"
            )
            s3.put_object(
                Bucket="gold",
                Key=f"simz/mysql_diff/incremental/{run_ts}/antiga_to_nova/{table}.sql",
                Body=(header + "\n".join(sql_a2n) + "\n").encode("utf-8"),
                ContentType="text/plain; charset=utf-8",
            )

        if sql_nov:
            header = (
                f"-- SIMZ Incremental | {run_ts} | {table} | nova preserve\n"
                f"-- nova_new (INSERT seguro): {nova_new_count:,}\n"
                f"-- nova_div (UPDATE opcional): {nova_div_count:,}\n\n"
            )
            s3.put_object(
                Bucket="gold",
                Key=f"simz/mysql_diff/incremental/{run_ts}/nova_preserve/{table}.sql",
                Body=(header + "\n".join(sql_nov) + "\n").encode("utf-8"),
                ContentType="text/plain; charset=utf-8",
            )

        # ── Atualiza watermarks ───────────────────────────────────────────
        new_wm.setdefault(table, {})
        if not df_a_new.empty:
            new_wm[table]["antiga"] = int(df_a_new[pk_col].max())
        if not df_n_new.empty:
            new_wm[table]["nova"] = int(df_n_new[pk_col].max())

        total_insert   += missing_count
        total_update   += divergent_count
        total_nova_new += nova_new_count
        total_nova_div += nova_div_count

        status = "DIFF" if changed else "OK"
        print(
            f"[{status}] {table}: "
            f"a_new={len(df_a_new):,} n_new={len(df_n_new):,}  "
            f"insert={missing_count:,} update={divergent_count:,}  "
            f"nova_new={nova_new_count:,} nova_div={nova_div_count:,}"
        )
        summary.append({
            "table": table, "status": status,
            "insert": missing_count, "update": divergent_count,
            "nova_new": nova_new_count, "nova_div": nova_div_count,
        })

    # ── Persiste watermarks atualizados ──────────────────────────────────────
    _save_watermarks(s3, new_wm)

    # ── Salva summary JSON ────────────────────────────────────────────────────
    import json
    run_summary = {
        "run_ts": run_ts, "run_date": run_date,
        "initialized": initialized_tables,
        "total_insert": total_insert, "total_update": total_update,
        "total_nova_new": total_nova_new, "total_nova_div": total_nova_div,
        "tables": summary,
    }
    s3.put_object(
        Bucket="gold",
        Key=f"simz/mysql_diff/incremental/{run_ts}/summary.json",
        Body=json.dumps(run_summary, indent=2, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )

    for eng in engines.values():
        eng.dispose()

    # ── Log final ─────────────────────────────────────────────────────────────
    if initialized_tables:
        print(f"\n[PRIMEIRO RUN] Watermarks inicializados para {len(initialized_tables)} tabelas.")
        print("Próxima execução (em 30 min) começará a capturar diferenças.")
    else:
        print(f"\n{'─'*60}")
        print(f"  INCREMENTAL {run_ts}")
        print(f"  antiga→nova : INSERT={total_insert:,}  UPDATE={total_update:,}")
        print(f"  nova_preserve: nova_new={total_nova_new:,}  nova_div={total_nova_div:,}")
        print(f"{'─'*60}")
        if total_insert + total_update + total_nova_new + total_nova_div == 0:
            print("  Nenhuma nova diferença detectada neste ciclo.")

    context["task_instance"].xcom_push(key="total_insert",   value=total_insert)
    context["task_instance"].xcom_push(key="total_update",   value=total_update)
    context["task_instance"].xcom_push(key="total_nova_new", value=total_nova_new)


def write_pipeline_audit(**context) -> None:
    ins = context["task_instance"].xcom_pull(task_ids="run_incremental", key="total_insert")   or 0
    upd = context["task_instance"].xcom_pull(task_ids="run_incremental", key="total_update")   or 0
    nov = context["task_instance"].xcom_pull(task_ids="run_incremental", key="total_nova_new") or 0
    _write_audit(
        dag_id=context["dag"].dag_id,
        run_id=context["run_id"],
        layer="gold",
        status="success",
        row_count=ins + upd,
        notes=f"dataset={DATASET} insert={ins} update={upd} nova_new={nov}",
    )


with DAG(
    dag_id=DAG_ID,
    description="[SIMZ] Incremental 30min — watermark por ID, sem CDC (log_bin=OFF no DBAaS)",
    default_args=DEFAULT_ARGS,
    schedule_interval="*/30 * * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["simz", "mysql", "migration", "diff", "incremental", "watermark"],
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id="start")

    run = PythonOperator(
        task_id="run_incremental",
        python_callable=run_incremental,
    )

    audit = PythonOperator(
        task_id="write_pipeline_audit",
        python_callable=write_pipeline_audit,
        trigger_rule="all_done",
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    start >> run >> audit >> end
