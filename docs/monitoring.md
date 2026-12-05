# Monitoring with Grafana

Grafana shows the operators whether the platform runs: the sensor stream, the Airflow
batch jobs and the freshness of the serving layer. Field alerts for the grower are a
different thing (`gold.alert_event`, shown by the web app).

Open http://localhost:3000 (login `admin` / `admin`, or `GRAFANA_ADMIN_USER` /
`GRAFANA_ADMIN_PASSWORD` from `.env`). Everything is provisioned from
`infrastructure/grafana/` when the container starts; nothing has to be clicked together.

```
infrastructure/grafana/
├── provisioning/datasources/sesame.yaml     two Postgres data sources (login grafana_ro)
├── provisioning/dashboards/sesame.yaml      loads the JSON files below into folder "Sesame"
├── provisioning/alerting/sesame-alerts.yaml six alert rules
└── dashboards/*.json                        the three dashboards
```

## Where the numbers come from

Grafana only reads Postgres, with the read-only login `grafana_ro`
(`python -m common.init_grafana`, run by `airflow-init`):

| Data source | Database | Tables |
|---|---|---|
| `Sesame serving` (uid `sesame-pg`) | `sesame` | schema `serving` (filled by `serving_export` and the stream) and schema `ops` |
| `Airflow metadata` (uid `airflow-pg`) | `airflow` | `dag_run`, `task_instance` only |

Schema `ops` (`src/lakehouse/ops.py`) is written by the sensor stream
(`src/jobs/sensor_stream.py`, login `data_platform`):

| Table | One row per | Holds |
|---|---|---|
| `ops.stream_batch` | Silver micro-batch | messages, accepted readings, quarantined, sent to the DLQ, processing time, Kafka → Bronze and Kafka → Silver latency (p50, p95) |
| `ops.stream_batch_rule` | micro-batch and quality rule | rejected messages per rule |
| `ops.stream_progress` | progress report of a query | input and processing rate, trigger duration, Kafka offsets behind latest |

The stream copies the query progress every 30 s. Spark keeps the Kafka offsets in its
checkpoint, not in a consumer group, so the backlog comes from the query progress
(`maxOffsetsBehindLatest`) and not from a Kafka exporter. A failed metrics write is
logged and never stops the stream. Rows older than 30 days are deleted once an hour.

## Supabase

A third data source, `Supabase` (uid `supabase-pg`,
`provisioning/datasources/supabase.yaml`), reads a Supabase project with a read-only
role. Set it up once:

1. In the Supabase SQL editor, create the role (choose your own password):

   ```sql
   CREATE ROLE grafana_ro WITH LOGIN PASSWORD 'choose-a-long-password';
   ALTER ROLE grafana_ro SET default_transaction_read_only = on;
   GRANT USAGE ON SCHEMA serving TO grafana_ro;
   GRANT SELECT ON ALL TABLES IN SCHEMA serving TO grafana_ro;
   ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO grafana_ro;
   ```

   The project holds a copy of the serving schema (`serving.*`). Tables with row level
   security (RLS) return no rows to this role until a policy allows it, for example
   `CREATE POLICY grafana_read ON serving.<table> FOR SELECT TO grafana_ro USING (true);`.
2. In the Supabase dashboard open **Connect → Session pooler** and copy the host and
   port into `.env` (`SUPABASE_DB_HOST`, `SUPABASE_DB_PORT`). The user is
   `grafana_ro.<project-ref>`; put it and the password in `SUPABASE_DB_USER` and
   `SUPABASE_DB_PASSWORD`. The direct host `db.<project-ref>.supabase.co` is IPv6-only
   and usually not reachable from Docker.
3. Recreate Grafana so it reads the new values:
   `docker compose up -d --force-recreate grafana`. Connections → Data sources →
   Supabase → **Test** should say "Database Connection OK".

## Dashboards

| Dashboard | For | Panels |
|---|---|---|
| **Sesame · Pipeline health** (home) | is everything running? | stream heartbeat, messages, throughput, rejected share, Silver latency p95, Kafka backlog; messages and latency per micro-batch; latest DAG runs, failed tasks, task durations; age of the serving tables, NASA POWER lag, open critical alerts |
| **Sesame · Data quality & devices** | is the data good? | rejected messages per rule; rejected per reading day (`serving.data_quality_daily`); device health (coverage, battery, signal); readings per device and hour; plot sensors vs NASA POWER (rain, Tmax). Filter: farm |
| **Sesame · Farms & seasons** (data source Supabase) | the crop | plot status today; for one season: depletion vs RAW/TAW, Ks and Kc, rain and irrigation, ET0/ETm/ETa, soil moisture and oxygen, temperature, stress days, with alerts drawn as bands; alerts and field operations; season totals of all farms; region depletion and rain |
| **Sesame · Stream benchmark** | evaluation runs | totals of one run (B3/B4 of `docs/evaluation.md`): messages, accepted, quarantined, DLQ, processing time, throughput, latency; one row per micro-batch |

Notes for the demo data:

- The demo season (Dong Xuan 2025-26) lies in the past. Panels on reading time
  (`serving.sensor_recent`, `serving.weather_daily`) need a time range inside that season,
  for example 2026-03-01 to 2026-03-10 after a backfill. Panels on processing time
  (`ops.*`, Airflow) work with "Last 6 hours".
- "NASA POWER lag" and "Newest reading in serving" stay red for the past season. Run the
  producer in live mode (`--mode live`) to see the device panels and the silent-node
  alert react in real time.
- The latencies in `ops.stream_batch` are per-batch approximations. The numbers of the
  report come from `evaluate_pipeline.py latency`, which measures every message.

## Alert rules

| Rule | Fires when | Severity |
|---|---|---|
| Sensor stream down | no stream progress for 5 minutes | critical |
| Many sensor messages rejected | more than 5 % of at least 200 messages in the last hour | warning |
| Sensor stream falling behind Kafka | more than 50 000 messages behind for 10 minutes | warning |
| Sensor node went silent | a node that sent data in the last day is silent for 30 minutes | warning |
| Airflow task failed | a Sesame task failed after its retries in the last 24 hours | warning |
| Serving layer not refreshed | `serving.season_daily` older than 26 hours | warning |

They go to the default contact point. For Slack or Telegram: Alerting → Contact points →
add one, then Alerting → Notification policies → set it as the default.

## Changing a dashboard

Edit it in the UI (provisioned dashboards may be edited, but a restart reloads the file),
then Share → Export → Save to file, replace the JSON in `infrastructure/grafana/dashboards/`
and commit it. `tests/test_grafana.py` checks that every query reads only tables that
exist and never writes.

## Start, restart, check

```bash
# after pulling these changes: re-run airflow-init (creates grafana_ro and the ops tables),
# reload the stream code, start Grafana
docker compose --env-file .env -f infrastructure/docker/docker-compose.yml up -d
docker compose --env-file .env -f infrastructure/docker/docker-compose.yml restart spark-streaming

docker logs airflow-init 2>&1 | grep -E "Serving ready|Grafana login ready"
docker logs grafana 2>&1 | grep -iE "provision|error" | tail
docker exec airflow-postgres psql -U airflow -d sesame -c \
  "SELECT recorded_at, batch_id, messages, readings, quarantined FROM ops.stream_batch ORDER BY 1 DESC LIMIT 5;"
```
