---
name: project-simz-mysql-diff
description: Pipeline de análise de gap entre dois bancos MySQL SIMZ após migração com backup desatualizado — gera SQL de sync e preserve
metadata:
  type: project
---

Pipeline em `dags/simz/mysql_migration_diff/` (4 DAGs) para comparar:
- **Base antiga**: simz2019.mysql.dbaas.com.br / banco simz2019 (parou sexta 2026-06-05)
- **Base nova**: simz2019_2.mysql.dbaas.com.br / banco simz2019_2 (recebe dados desde 2026-06-05)

**Why:** A nova base não recebeu o backup mais atualizado da antiga. Gap de dados a ser sincronizado e monitorado continuamente.

**Método de comparação:** Hash SHA-256 de todas as colunas de dados (não PK-only). PK usada apenas para categorizar o tipo:
- `missing` — PK ausente na nova → INSERT
- `divergent` — mesmo PK, conteúdo diferente (colisão de auto-increment) → UPDATE

**Resultado do diff completo (2026-06-08, hash-based):**
- 22 tabelas na antiga, 23 na nova (UploadTeste = nova, vazia)
- **antiga→nova**: 1.100 INSERTs (missing) + 2.150 UPDATEs (divergent) = 3.250 gap total
- **nova_preserve**: 43 INSERTs seguros + 2.150 UPDATEs opcionais (após restore)

**Tabelas críticas:**
| Tabela | missing | divergent | nova_new | nova_div |
|---|---|---|---|---|
| Usuarios | 106 | 1.921 | 8 | 1.921 |
| Reservas | 393 | 85 | 31 | 85 |
| Documentos | 220 | 8 | 0 | 8 |
| Convidados | 129 | 0 | 0 | 0 |
| ObrasImoveisAtualizacoes | 116 | 3 | 0 | 3 |
| FaleConosco | 77 | 19 | 0 | 19 |
| Doc_Sindico | 0 | 89 | 0 | 89 |

**Saídas Gold (por run_date):**
- `antiga_to_nova/{table}.sql` — aplicar na nova para sincronizar
- `nova_preserve/{table}.sql` — reaplicar após restore (2 blocos: INSERT safe + UPDATE opcional)
- `field_diff/{table}.parquet` — diff campo a campo dos divergent

**Pipeline:**
- DAG 01-04 `@daily` → scan completo (detecta updates em rows existentes)
- DAG 05 `*/30 * * * *` → incremental watermark por ID (só rows novas, sem reprocessar histórico)
- CDC real inviável: DBAaS tem `log_bin=OFF`, sem privilégios `REPLICATION_CLIENT/SLAVE`

**Credenciais:** `.env` (gitignored) — `AIRFLOW_CONN_MYSQL_SIMZ2019_ANTIGA` e `AIRFLOW_CONN_MYSQL_SIMZ2019_NOVA`.
