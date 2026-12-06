"""common.sync_supabase: settings, DDL planning and (with a scratch Postgres) the copy itself.

The copy test needs a Postgres it may create databases on, given as an admin DSN:
    SESAME_SYNC_TEST_ADMIN_DSN=postgresql://airflow:airflow@localhost:5433/postgres pytest tests/test_sync_supabase.py
"""
import os
import uuid

import pytest

from common import sync_supabase as sync
from lakehouse import serving

ENV = {
    "SERVING_JDBC_URL": "jdbc:postgresql://postgres:5432/sesame",
    "SERVING_DB_USER": "data_platform",
    "SERVING_DB_PASSWORD": "pw",
    "SUPABASE_DB_HOST": " aws-0-ap-southeast-1.pooler.supabase.com ",
    "SUPABASE_DB_USER": "postgres.ref",
    "SUPABASE_DB_PASSWORD": "p@ss:/#word",
}


def test_target_settings_take_separate_variables_so_passwords_need_no_escaping():
    t = sync.target_settings(ENV)
    assert t["host"] == "aws-0-ap-southeast-1.pooler.supabase.com"
    assert (t["port"], t["dbname"], t["sslmode"]) == (5432, "postgres", "require")
    assert t["password"] == "p@ss:/#word"
    assert sync.target_settings({}) is None
    assert sync.target_settings({"SUPABASE_DB_HOST": "  "}) is None


def test_source_settings_from_the_jdbc_url():
    s = sync.source_settings(ENV)
    assert (s["host"], s["port"], s["dbname"], s["user"]) == ("postgres", 5432, "sesame", "data_platform")
    with pytest.raises(SystemExit):
        sync.source_settings({})


def test_unconfigured_run_exits_99_so_airflow_skips_the_task(capsys):
    assert sync.main([], environ={}) == sync.SKIP_EXIT_CODE
    assert "SUPABASE_DB_HOST" in capsys.readouterr().out


def test_selected_tables():
    assert [t.name for t in sync.selected_tables()] == list(serving.TABLES)
    assert [t.name for t in sync.selected_tables(["sensor_recent"])] == ["sensor_recent"]
    with pytest.raises(SystemExit, match="nope"):
        sync.selected_tables(["nope"])


def test_schema_statements_recreate_only_tables_whose_columns_changed():
    recent, alerts = serving.TABLES["sensor_recent"], serving.TABLES["alerts"]
    existing = {"sensor_recent": ["device_id", "ts"], "alerts": list(reversed(alerts.column_names))}
    out = sync.schema_statements([recent, alerts], existing)
    assert out[0] == "CREATE SCHEMA IF NOT EXISTS serving"
    assert "DROP TABLE serving.sensor_recent CASCADE" in out
    assert not any(s.startswith("DROP TABLE serving.alerts") for s in out)   # same columns, other order
    assert sum(s.startswith("CREATE TABLE IF NOT EXISTS") for s in out) == 2


def test_grants_only_for_roles_that_exist():
    assert sync.grant_statements([]) == []
    assert sync.grant_statements(["anon", "authenticated"]) == [
        "GRANT USAGE ON SCHEMA serving TO anon, authenticated",
        "GRANT SELECT ON ALL TABLES IN SCHEMA serving TO anon, authenticated",
    ]


ADMIN_DSN = os.getenv("SESAME_SYNC_TEST_ADMIN_DSN")


@pytest.fixture
def databases():
    psycopg2 = pytest.importorskip("psycopg2")
    if not ADMIN_DSN:
        pytest.skip("SESAME_SYNC_TEST_ADMIN_DSN not set")
    names = [f"sync_test_{kind}_{uuid.uuid4().hex[:8]}" for kind in ("src", "dst")]
    admin = psycopg2.connect(ADMIN_DSN)
    admin.autocommit = True
    with admin.cursor() as cur:
        for name in names:
            cur.execute(f"CREATE DATABASE {name}")
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'anon'")
        if not cur.fetchone():
            cur.execute("CREATE ROLE anon NOLOGIN")
    base = ADMIN_DSN.rsplit("/", 1)[0]
    conns = [psycopg2.connect(f"{base}/{name}") for name in names]
    yield conns
    for conn in conns:
        conn.close()
    with admin.cursor() as cur:
        for name in names:
            cur.execute(f"DROP DATABASE IF EXISTS {name}")
    admin.close()


def test_sync_replaces_the_replica_in_one_go(databases):
    source, target = databases
    with source.cursor() as cur:
        cur.execute("CREATE SCHEMA serving")
        for statement in serving.ddl_statements():
            cur.execute(statement)
        cur.execute("INSERT INTO serving.sensor_recent (device_id, plot_id, farm_id, ts, vwc_pct, battery_pct) VALUES "
                    "('D1', 'P1', 'F1', '2026-03-10T00:00:00Z', 21.5, 80), "
                    "('D1', 'P1', 'F1', '2026-03-10T00:15:00Z', 21.0, 79), "
                    "('D2', 'P1', 'F1', '2026-03-10T00:00:00Z', 18.2, 55)")
        cur.execute("INSERT INTO serving.alerts (alert_id, season_id, farm_id, rule, severity, message) "
                    "VALUES ('a1', 'S1', 'F1', 'water_stress', 'warning', 'Cây thiếu nước')")
    source.commit()
    with target.cursor() as cur:   # an old replica: wrong columns and stale rows
        cur.execute("CREATE SCHEMA serving")
        cur.execute("CREATE TABLE serving.sensor_recent (device_id text, ts timestamptz, PRIMARY KEY (device_id, ts))")
        cur.execute("INSERT INTO serving.sensor_recent VALUES ('OLD', now())")
    target.commit()

    counts = sync.sync(source, target, sync.selected_tables())
    assert counts["sensor_recent"] == 3 and counts["alerts"] == 1 and counts["farm_status"] == 0

    with target.cursor() as cur:
        cur.execute("SELECT device_id, vwc_pct FROM serving.sensor_recent ORDER BY device_id, ts")
        assert cur.fetchall() == [("D1", 21.5), ("D1", 21.0), ("D2", 18.2)]
        cur.execute("SELECT message FROM serving.alerts")
        assert cur.fetchone() == ("Cây thiếu nước",)
        cur.execute("SELECT device_id, battery_pct FROM serving.device_health ORDER BY 1")
        assert cur.fetchall() == [("D1", 79.0), ("D2", 55.0)]
        cur.execute("SELECT has_schema_privilege('anon', 'serving', 'usage'), "
                    "has_table_privilege('anon', 'serving.sensor_recent', 'select')")
        assert cur.fetchone() == (True, True)

    # a second run (sensor_recent only) replaces rather than appends
    with source.cursor() as cur:
        cur.execute("DELETE FROM serving.sensor_recent WHERE device_id = 'D2'")
    source.commit()
    assert sync.sync(source, target, sync.selected_tables(["sensor_recent"])) == {"sensor_recent": 2}
