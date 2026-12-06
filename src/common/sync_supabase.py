"""Copy the serving tables to the Supabase replica the data dashboard reads (web/dashboard.html).

Run by Airflow after serving_export (every table, daily) and every 15 minutes for
sensor_recent alone (DAG sesame_supabase_sync):

    python -m common.sync_supabase                      # every serving table
    python -m common.sync_supabase --tables sensor_recent

Source: the local serving database (SERVING_JDBC_URL, data_platform login).
Target: Supabase Postgres, from SUPABASE_DB_HOST, SUPABASE_DB_USER and SUPABASE_DB_PASSWORD
(optional SUPABASE_DB_PORT, default 5432 = session pooler, and SUPABASE_DB_NAME, default
postgres). Separate variables rather than a URL, so a password needs no URL escaping.
Exit code 99 when SUPABASE_DB_HOST is not set (the Airflow task is then skipped).

The replica holds no data of its own, so each run replaces the tables it copies:
  1. create schema serving and any missing table; a table whose columns no longer match
     lakehouse.serving is dropped and recreated (a schema change in the platform);
  2. in ONE transaction: TRUNCATE the tables, COPY them from a single source snapshot,
     recreate the device_health view, grant read access to anon/authenticated;
  3. check that every table has as many rows as the snapshot had.
The dashboard therefore sees the old data or the new data, never a half-copied table.
"""
import argparse
import io
import os
import sys
from urllib.parse import urlparse

from lakehouse import serving

SKIP_EXIT_CODE = 99
READ_ROLES = ("anon", "authenticated")   # Supabase's API roles; absent on a plain Postgres


def target_settings(environ=os.environ):
    """psycopg2 connect() arguments for Supabase, or None when it is not configured."""
    host = environ.get("SUPABASE_DB_HOST", "").strip()
    if not host:
        return None
    return {"host": host, "port": int(environ.get("SUPABASE_DB_PORT", "5432") or 5432),
            "dbname": environ.get("SUPABASE_DB_NAME", "postgres") or "postgres",
            "user": environ.get("SUPABASE_DB_USER", "").strip(),
            "password": environ.get("SUPABASE_DB_PASSWORD", ""),
            "sslmode": environ.get("SUPABASE_DB_SSLMODE", "require") or "require",
            "connect_timeout": 15, "application_name": "sesame_sync_supabase"}


def source_settings(environ=os.environ):
    """psycopg2 connect() arguments for the local serving database, from SERVING_JDBC_URL."""
    url = environ.get("SERVING_JDBC_URL", "")
    if not url.startswith("jdbc:postgresql://"):
        raise SystemExit("SERVING_JDBC_URL is not set (jdbc:postgresql://host:port/db)")
    parsed = urlparse(url[len("jdbc:"):])
    return {"host": parsed.hostname, "port": parsed.port or 5432, "dbname": parsed.path.lstrip("/"),
            "user": environ.get("SERVING_DB_USER", serving.DATA_ROLE),
            "password": environ.get("SERVING_DB_PASSWORD", ""), "application_name": "sesame_sync_supabase"}


def selected_tables(names=None):
    """ServingTable objects to copy, in lakehouse.serving order; unknown names raise."""
    if not names:
        return list(serving.TABLES.values())
    unknown = sorted(set(names) - set(serving.TABLES))
    if unknown:
        raise SystemExit(f"unknown serving table(s): {', '.join(unknown)}")
    return [t for t in serving.TABLES.values() if t.name in names]


def schema_statements(tables, existing_columns):
    """DDL that makes the target ready for `tables`.

    existing_columns: {table name: [column, ...]} for the tables already on the target.
    A table whose column set differs from its definition is dropped first (CASCADE also
    drops the device_health view, which the copy transaction recreates).
    """
    out = [f"CREATE SCHEMA IF NOT EXISTS {serving.SCHEMA}"]
    for table in tables:
        have = existing_columns.get(table.name)
        if have is not None and set(have) != set(table.column_names):
            out.append(f"DROP TABLE {table.qualified} CASCADE")
        out.append(serving.table_ddl(table))
    return out


def grant_statements(roles):
    """Read access for the Supabase API roles that exist on the target."""
    if not roles:
        return []
    who = ", ".join(roles)
    return [f"GRANT USAGE ON SCHEMA {serving.SCHEMA} TO {who}",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {serving.SCHEMA} TO {who}"]


def _existing_columns(cur):
    cur.execute("SELECT table_name, column_name FROM information_schema.columns "
                "WHERE table_schema = %s ORDER BY table_name, ordinal_position", (serving.SCHEMA,))
    out = {}
    for table, column in cur.fetchall():
        out.setdefault(table, []).append(column)
    return out


def _copy(source, target, tables, roles, expected):
    """TRUNCATE + COPY every table, recreate the view, grant; fills expected = {table: source rows}."""
    with source.cursor() as src, target.cursor() as dst:
        dst.execute("TRUNCATE " + ", ".join(t.qualified for t in tables))
        for table in tables:
            cols = ", ".join(table.column_names)
            src.execute(f"SELECT count(*) FROM {table.qualified}")
            expected[table.name] = src.fetchone()[0]
            buffer = io.BytesIO()   # text COPY: tolerant of small type differences on the target
            src.copy_expert(f"COPY (SELECT {cols} FROM {table.qualified}) TO STDOUT", buffer)
            buffer.seek(0)
            dst.copy_expert(f"COPY {table.qualified} ({cols}) FROM STDIN", buffer)
        dst.execute(serving.DEVICE_HEALTH_VIEW.strip())
        for statement in grant_statements(roles):
            dst.execute(statement)


def sync(source, target, tables):
    """Copy `tables` from the source connection to the target connection. Returns {table: rows}."""
    with target.cursor() as cur:
        for statement in schema_statements(tables, _existing_columns(cur)):
            cur.execute(statement)
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (list(READ_ROLES),))
        roles = sorted(r for (r,) in cur.fetchall())
    target.commit()

    # One snapshot of the source: the stream keeps writing sensor_recent meanwhile.
    source.set_session(isolation_level="REPEATABLE READ", readonly=True)
    expected = {}
    try:
        _copy(source, target, tables, roles, expected)
    except Exception:
        target.rollback()   # the replica keeps its previous data
        raise
    finally:
        source.rollback()
        source.set_session(isolation_level="DEFAULT", readonly="DEFAULT")
    target.commit()

    with target.cursor() as cur:
        actual = {}
        for table in tables:
            cur.execute(f"SELECT count(*) FROM {table.qualified}")
            actual[table.name] = cur.fetchone()[0]
    wrong = {name: (expected[name], actual[name]) for name in expected if expected[name] != actual[name]}
    if wrong:
        raise RuntimeError(f"row counts differ after the copy (source, Supabase): {wrong}")
    return actual


def main(argv=None, environ=os.environ):
    ap = argparse.ArgumentParser(description="Copy the serving tables to the Supabase replica")
    ap.add_argument("--tables", nargs="+", help="tables to copy (default: every serving table)")
    args = ap.parse_args(argv)
    tables = selected_tables(args.tables)
    target_args = target_settings(environ)
    if target_args is None:
        print("SUPABASE_DB_HOST is not set: nothing to sync")
        return SKIP_EXIT_CODE

    import psycopg2   # only needed when there is something to do

    source = psycopg2.connect(**source_settings(environ))
    try:
        target = psycopg2.connect(**target_args)
    except psycopg2.OperationalError as error:
        source.close()
        # the message never contains the password
        raise SystemExit(f"cannot connect to Supabase at {target_args['host']}:{target_args['port']} "
                         f"as {target_args['user']}: {error}".strip())
    try:
        counts = sync(source, target, tables)
    finally:
        source.close()
        target.close()
    for name, rows in counts.items():
        print(f"  {serving.SCHEMA}.{name:<20} {rows:>7} rows")
    print(f"Supabase replica up to date: {len(counts)} table(s), {sum(counts.values())} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
