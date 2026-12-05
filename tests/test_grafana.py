"""Grafana provisioning: dashboards and alert rules only read tables that exist."""
import json
import re
from pathlib import Path

import pytest

from lakehouse import ops, serving

GRAFANA = Path(__file__).resolve().parents[1] / "infrastructure" / "grafana"
DASHBOARDS = sorted((GRAFANA / "dashboards").glob("*.json"))
DATASOURCES = {"sesame-pg": "sesame", "airflow-pg": "airflow"}
SUPABASE = "supabase-pg"   # copy of the serving schema on Supabase

# Tables each data source may query
SESAME_TABLES = ({f"{serving.SCHEMA}.{t}" for t in serving.TABLES} | {f"{serving.SCHEMA}.device_health"}
                 | {f"{ops.SCHEMA}.{t}" for t in ops.TABLES})
AIRFLOW_TABLES = set(ops.AIRFLOW_TABLES)


def panels(dashboard):
    for panel in dashboard["panels"]:
        yield panel
        yield from panel.get("panels", [])


def queries():
    for path in DASHBOARDS:
        dashboard = json.loads(path.read_text())
        for panel in panels(dashboard):
            for target in panel.get("targets", []):
                yield path.name, panel["title"], target["datasource"]["uid"], target["rawSql"]
        for variable in dashboard["templating"]["list"]:
            yield path.name, f"${variable['name']}", variable["datasource"]["uid"], variable["query"]
        for annotation in dashboard["annotations"]["list"]:
            if "target" in annotation:
                yield path.name, annotation["name"], annotation["datasource"]["uid"], annotation["target"]["rawSql"]


def tables_used(sql, datasource):
    if datasource in ("sesame-pg", SUPABASE):
        return set(re.findall(r"\b((?:serving|ops)\.\w+)", sql))
    # FROM / JOIN followed by a table, but not the FROM of extract(epoch FROM ...)
    return set(re.findall(r"(?<!epoch )\b(?:FROM|JOIN)\s+(\w+)", sql, flags=re.IGNORECASE))


def test_three_dashboards_with_unique_uids_and_panel_ids():
    assert [p.name for p in DASHBOARDS] == ["sesame-data-quality.json", "sesame-farms-seasons.json",
                                            "sesame-nong-dan.json", "sesame-pipeline-health.json",
                                            "sesame-stream-benchmark.json"]
    uids = [json.loads(p.read_text())["uid"] for p in DASHBOARDS]
    assert len(set(uids)) == len(uids)
    for path in DASHBOARDS:
        ids = [p["id"] for p in panels(json.loads(path.read_text()))]
        assert len(set(ids)) == len(ids), path.name


@pytest.mark.parametrize("dashboard, panel, datasource, sql", list(queries()))
def test_queries_read_known_tables_only(dashboard, panel, datasource, sql):
    assert datasource in DATASOURCES or datasource == SUPABASE
    used = tables_used(sql, datasource)
    allowed = {"sesame-pg": SESAME_TABLES, "airflow-pg": AIRFLOW_TABLES,
               SUPABASE: {t for t in SESAME_TABLES if t.startswith(serving.SCHEMA + ".")}}[datasource]
    assert used, f"{dashboard} / {panel}: no table found in the query"
    assert used <= allowed, f"{dashboard} / {panel}: unknown tables {used - allowed}"
    assert not re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE)\b", sql, flags=re.IGNORECASE)


def test_home_dashboard_and_datasources_are_provisioned():
    yaml = pytest.importorskip("yaml")
    sources = yaml.safe_load((GRAFANA / "provisioning" / "datasources" / "sesame.yaml").read_text())
    assert {d["uid"]: d["jsonData"]["database"] for d in sources["datasources"]} == DATASOURCES
    assert all(d["user"] == ops.GRAFANA_ROLE for d in sources["datasources"])
    compose = yaml.safe_load((GRAFANA.parent / "docker" / "docker-compose.yml").read_text())
    home = compose["services"]["grafana"]["environment"]["GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH"]
    assert Path(home).name in {p.name for p in DASHBOARDS}
    assert "python -m common.init_grafana" in compose["services"]["airflow-init"]["command"][-1]


def test_alert_rules_query_known_tables_and_have_a_condition():
    yaml = pytest.importorskip("yaml")
    alerts = yaml.safe_load((GRAFANA / "provisioning" / "alerting" / "sesame-alerts.yaml").read_text())
    rules = [rule for group in alerts["groups"] for rule in group["rules"]]
    assert len({r["uid"] for r in rules}) == len(rules) == 6
    for rule in rules:
        refs = {d["refId"]: d for d in rule["data"]}
        assert rule["condition"] in refs
        query = refs["A"]
        assert query["datasourceUid"] in DATASOURCES
        used = tables_used(query["model"]["rawSql"], query["datasourceUid"])
        allowed = SESAME_TABLES if query["datasourceUid"] == "sesame-pg" else AIRFLOW_TABLES
        assert used and used <= allowed, rule["title"]


def test_all_value_keeps_sql_valid_without_options():
    # With no farms yet (empty serving tables) "All" must still give valid SQL
    for path in DASHBOARDS:
        for variable in json.loads(path.read_text())["templating"]["list"]:
            if variable.get("includeAll"):
                assert variable.get("allValue"), f"{path.name}: ${variable['name']} needs an allValue"


def test_supabase_source_takes_every_secret_from_the_environment():
    yaml = pytest.importorskip("yaml")
    text = (GRAFANA / "provisioning" / "datasources" / "supabase.yaml").read_text()
    source = yaml.safe_load(text)["datasources"][0]
    assert source["uid"] == "supabase-pg" and source["jsonData"]["sslmode"] == "require"
    for value in (source["url"], source["user"], source["jsonData"]["database"],
                  source["secureJsonData"]["password"]):
        assert value.startswith("${SUPABASE_DB_"), value
    compose = yaml.safe_load((GRAFANA.parent / "docker" / "docker-compose.yml").read_text())
    env = compose["services"]["grafana"]["environment"]
    assert {"SUPABASE_DB_HOST", "SUPABASE_DB_PORT", "SUPABASE_DB_NAME", "SUPABASE_DB_USER",
            "SUPABASE_DB_PASSWORD"} <= set(env)
