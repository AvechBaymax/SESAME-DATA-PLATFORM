"""Read-only Postgres login for Grafana (idempotent).

Run by the airflow-init container after `airflow db migrate` (the Airflow tables
must exist):  python -m common.init_grafana

  - role grafana_ro (password GRAFANA_DB_PASSWORD), read-only by default
  - database SERVING_DB (default sesame): SELECT on schemas serving and ops,
    also on tables created there later by data_platform
  - Airflow database: SELECT on dag_run and task_instance only
"""
import os
import sys

import psycopg2
from psycopg2 import sql

from common.init_catalog import admin_dsn
from common.init_serving import _dsn_for, ensure_role
from lakehouse import ops, serving


def _run(dsn, statements):
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for statement in statements:
                cur.execute(statement)
    finally:
        conn.close()


def main():
    dsn = admin_dsn()
    if not dsn.startswith("postgresql://"):
        print("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN is not a Postgres URL", file=sys.stderr)
        return 1
    serving_db = os.getenv("SERVING_DB", "sesame")
    airflow_db = dsn.rpartition("/")[2].split("?")[0]
    role = sql.Identifier(ops.GRAFANA_ROLE)

    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            ensure_role(cur, ops.GRAFANA_ROLE, os.getenv("GRAFANA_DB_PASSWORD", "grafana_ro_dev"))
            # Dashboards never write: every session of the role is read-only
            cur.execute(sql.SQL("ALTER ROLE {} SET default_transaction_read_only = on").format(role))
            for database in (serving_db, airflow_db):
                cur.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(database), role))
    finally:
        conn.close()

    _run(_dsn_for(dsn, serving_db), ops.grafana_grant_statements(serving.SCHEMA, serving.DATA_ROLE))
    _run(dsn, ops.airflow_grant_statements())
    print(f"Grafana login ready: {ops.GRAFANA_ROLE} reads {serving_db} "
          f"({serving.SCHEMA}, {ops.SCHEMA}) and {airflow_db} ({', '.join(ops.AIRFLOW_TABLES)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
