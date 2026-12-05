"""Operational metrics of the sensor stream for the Grafana dashboards (Postgres schema `ops`).

Plain Python (no pyspark or psycopg2 import), so the SQL can be unit-tested.

  ops.stream_batch       one row per Silver micro-batch: messages, accepted readings,
                         quarantined, DLQ, processing time and Kafka -> table latency
  ops.stream_batch_rule  rejected messages of a micro-batch per quality rule
  ops.stream_progress    StreamingQueryProgress of both stream queries (input and
                         processing rate, trigger duration, Kafka offsets behind latest)

Writers: jobs/sensor_stream.py (login data_platform, which owns the schema).
Readers: Grafana with the read-only login grafana_ro (common.init_grafana).
Rows older than RETENTION_DAYS are deleted by the stream once an hour.
"""
import math

SCHEMA = "ops"
GRAFANA_ROLE = "grafana_ro"
RETENTION_DAYS = 30

# Airflow metadata tables Grafana may read (DAG and task runs; no connections or variables).
AIRFLOW_TABLES = ("dag_run", "task_instance")

STREAM_BATCH_COLUMNS = (
    ("recorded_at", "timestamptz"),          # end of the micro-batch
    ("batch_id", "bigint"),
    ("messages", "integer"),                 # Bronze rows in the batch
    ("readings", "integer"),                 # valid readings after de-duplication in the batch
    ("quarantined", "integer"),              # messages that broke a rule
    ("sent_to_dlq", "integer"),              # of those, unreadable ones copied to the DLQ topic
    ("duration_s", "double precision"),      # processing time of the batch
    ("kafka_ts_min", "timestamptz"),
    ("kafka_ts_max", "timestamptz"),
    ("bronze_latency_p50_s", "double precision"),   # Bronze write time - Kafka timestamp
    ("bronze_latency_p95_s", "double precision"),
    ("silver_latency_p50_s", "double precision"),   # end of the batch - Kafka timestamp
    ("silver_latency_p95_s", "double precision"),
    ("silver_latency_max_s", "double precision"),
    ("serving_status", "text"),              # serving updated / serving failed / serving off
)

STREAM_BATCH_RULE_COLUMNS = (
    ("recorded_at", "timestamptz"),
    ("batch_id", "bigint"),
    ("dq_rule", "text"),
    ("rejected", "integer"),
)

STREAM_PROGRESS_COLUMNS = (
    ("progress_ts", "timestamptz"),          # trigger start (StreamingQueryProgress.timestamp)
    ("query_name", "text"),                  # sensor_bronze or sensor_silver
    ("batch_id", "bigint"),
    ("num_input_rows", "bigint"),
    ("input_rows_per_s", "double precision"),
    ("processed_rows_per_s", "double precision"),
    ("trigger_ms", "bigint"),                # durationMs.triggerExecution
    ("offsets_behind_avg", "double precision"),   # Kafka source only
    ("offsets_behind_max", "double precision"),
)

TABLES = {
    "stream_batch": (STREAM_BATCH_COLUMNS, ("recorded_at", "batch_id"), "recorded_at"),
    "stream_batch_rule": (STREAM_BATCH_RULE_COLUMNS, ("recorded_at", "batch_id", "dq_rule"), "recorded_at"),
    "stream_progress": (STREAM_PROGRESS_COLUMNS, ("query_name", "progress_ts"), "progress_ts"),
}


def ddl_statements():
    """Idempotent DDL of schema ops (run as data_platform by common.init_serving)."""
    out = []
    for name, (columns, keys, time_column) in TABLES.items():
        cols = ",\n    ".join(f"{c} {t}" for c, t in columns)
        out.append(f"CREATE TABLE IF NOT EXISTS {SCHEMA}.{name} (\n    {cols},\n"
                   f"    PRIMARY KEY ({', '.join(keys)})\n)")
        out += [f"ALTER TABLE {SCHEMA}.{name} ADD COLUMN IF NOT EXISTS {c} {t}" for c, t in columns]
        out.append(f"CREATE INDEX IF NOT EXISTS {name}_{time_column}_idx ON {SCHEMA}.{name} ({time_column})")
    return out


def grafana_grant_statements(serving_schema, data_role):
    """Read-only access for Grafana in the serving database (schemas serving and ops)."""
    out = []
    for schema in (serving_schema, SCHEMA):
        out += [
            f"GRANT USAGE ON SCHEMA {schema} TO {GRAFANA_ROLE}",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {GRAFANA_ROLE}",
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {data_role} IN SCHEMA {schema} "
            f"GRANT SELECT ON TABLES TO {GRAFANA_ROLE}",
        ]
    return out


def airflow_grant_statements():
    """Read-only access for Grafana to the DAG and task runs in the Airflow database."""
    return [f"GRANT USAGE ON SCHEMA public TO {GRAFANA_ROLE}"] + \
           [f"GRANT SELECT ON public.{t} TO {GRAFANA_ROLE}" for t in AIRFLOW_TABLES]


# ---- rows written by the stream ----------------------------------------------------------------

def literal(value):
    """SQL literal for a number, text, bool or None (NaN and infinity become NULL)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return "NULL" if math.isnan(value) or math.isinf(value) else repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def _epoch(value):
    return "NULL" if value is None else f"to_timestamp({literal(float(value))})"


def _insert(table, columns, values):
    keys = ", ".join(TABLES[table][1])
    return (f"INSERT INTO {SCHEMA}.{table} ({', '.join(columns)}) VALUES ({', '.join(values)}) "
            f"ON CONFLICT ({keys}) DO NOTHING")


def batch_statements(recorded_epoch, batch_id, stats, by_rule):
    """INSERTs for one micro-batch.

    recorded_epoch: end of the batch (epoch seconds); stats: dict with the columns of
    stream_batch (kafka_ts_min / kafka_ts_max as epoch seconds); by_rule: {dq_rule: count}.
    A replayed batch with the same end time is ignored (ON CONFLICT DO NOTHING).
    """
    columns, values = ["recorded_at", "batch_id"], [_epoch(recorded_epoch), literal(int(batch_id))]
    for name, _ in STREAM_BATCH_COLUMNS[2:]:
        if name not in stats:
            continue
        columns.append(name)
        values.append(_epoch(stats[name]) if name.startswith("kafka_ts") else literal(stats[name]))
    out = [_insert("stream_batch", columns, values)]
    for rule, count in sorted(by_rule.items()):
        out.append(_insert("stream_batch_rule", [c for c, _ in STREAM_BATCH_RULE_COLUMNS],
                           [_epoch(recorded_epoch), literal(int(batch_id)), literal(rule), literal(int(count))]))
    return out


def _number(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(number) or math.isinf(number) else number


def progress_row(query_name, progress):
    """A stream_progress row from a StreamingQueryProgress (dict form), or None without a timestamp."""
    if not progress or not progress.get("timestamp"):
        return None
    sources = progress.get("sources") or [{}]
    metrics = sources[0].get("metrics") or {}
    trigger = (progress.get("durationMs") or {}).get("triggerExecution")
    return {
        "progress_ts": progress["timestamp"],
        "query_name": query_name,
        "batch_id": progress.get("batchId"),
        "num_input_rows": progress.get("numInputRows"),
        "input_rows_per_s": _number(progress.get("inputRowsPerSecond")),
        "processed_rows_per_s": _number(progress.get("processedRowsPerSecond")),
        "trigger_ms": None if trigger is None else int(trigger),
        "offsets_behind_avg": _number(metrics.get("avgOffsetsBehindLatest")),
        "offsets_behind_max": _number(metrics.get("maxOffsetsBehindLatest")),
    }


def progress_statement(row):
    columns = [c for c, _ in STREAM_PROGRESS_COLUMNS]
    values = [f"{literal(row['progress_ts'])}::timestamptz"] + [literal(row[c]) for c in columns[1:]]
    return _insert("stream_progress", columns, values)


def prune_statements():
    """Delete metrics older than RETENTION_DAYS."""
    return [f"DELETE FROM {SCHEMA}.{name} WHERE {time_column} < now() - interval '{RETENTION_DAYS} days'"
            for name, (_, _, time_column) in TABLES.items()]
