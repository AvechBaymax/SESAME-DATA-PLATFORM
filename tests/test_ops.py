"""Stream metrics for Grafana (lakehouse.ops): DDL, rows from the stream, grants."""
from lakehouse import ops, serving

KAFKA_PROGRESS = {  # StreamingQueryProgress of the Bronze query, as PySpark returns it
    "id": "q1", "runId": "r1", "name": "sensor_bronze", "timestamp": "2026-12-02T09:00:00.000Z",
    "batchId": 7, "numInputRows": 50000, "inputRowsPerSecond": 833.3, "processedRowsPerSecond": 1890.2,
    "durationMs": {"addBatch": 25000, "triggerExecution": 26453},
    "sources": [{"description": "KafkaV2[Subscribe[sesame.sensor.raw]]", "numInputRows": 50000,
                 "metrics": {"avgOffsetsBehindLatest": "10429.0", "maxOffsetsBehindLatest": "10500",
                             "minOffsetsBehindLatest": "10350"}}],
}


def test_ddl_is_idempotent_and_keyed():
    ddl = ops.ddl_statements()
    for name, (columns, keys, time_column) in ops.TABLES.items():
        assert set(keys) <= {c for c, _ in columns}
        assert any(s.startswith(f"CREATE TABLE IF NOT EXISTS ops.{name} ") for s in ddl)
        assert f"CREATE INDEX IF NOT EXISTS {name}_{time_column}_idx ON ops.{name} ({time_column})" in ddl
    assert all("IF NOT EXISTS" in s for s in ddl)


def test_progress_row_reads_rates_and_kafka_backlog():
    row = ops.progress_row("sensor_bronze", KAFKA_PROGRESS)
    assert row["progress_ts"] == "2026-12-02T09:00:00.000Z"
    assert (row["batch_id"], row["num_input_rows"], row["trigger_ms"]) == (7, 50000, 26453)
    assert row["offsets_behind_avg"] == 10429.0 and row["offsets_behind_max"] == 10500.0
    sql = ops.progress_statement(row)
    assert sql.startswith("INSERT INTO ops.stream_progress (progress_ts, query_name, batch_id")
    assert "'2026-12-02T09:00:00.000Z'::timestamptz" in sql
    assert sql.endswith("ON CONFLICT (query_name, progress_ts) DO NOTHING")


def test_progress_row_without_kafka_metrics_or_rates():
    silver = {"timestamp": "2026-12-02T09:00:30.000Z", "batchId": 3, "numInputRows": 0,
              "durationMs": {}, "sources": [{"description": "iceberg", "numInputRows": 0}]}
    row = ops.progress_row("sensor_silver", silver)
    assert row["offsets_behind_max"] is None and row["input_rows_per_s"] is None and row["trigger_ms"] is None
    assert "NULL" in ops.progress_statement(row)
    assert ops.progress_row("sensor_silver", None) is None
    assert ops.progress_row("sensor_silver", {"batchId": 1}) is None


def test_batch_statements_one_row_per_batch_and_rule():
    stats = {"messages": 1000, "readings": 960, "quarantined": 30, "sent_to_dlq": 12, "duration_s": 4.2,
             "kafka_ts_min": 1764666000.0, "kafka_ts_max": 1764666060.5, "silver_latency_p95_s": float("nan"),
             "serving_status": "serving updated"}
    statements = ops.batch_statements(1764666120.0, 5, stats, {"valid_json": 12, "vwc_pct 0-60": 18})
    batch, *rules = statements
    assert batch.startswith("INSERT INTO ops.stream_batch (recorded_at, batch_id, messages")
    assert "to_timestamp(1764666000.0)" in batch and "'serving updated'" in batch
    assert "NULL" in batch                         # NaN latency is stored as NULL
    assert "silver_latency_p50_s" not in batch      # missing stats are left out
    assert len(rules) == 2 and all(r.startswith("INSERT INTO ops.stream_batch_rule") for r in rules)
    assert all(s.endswith("DO NOTHING") for s in statements)


def test_literal_escapes_text():
    assert ops.literal("it's") == "'it''s'"
    assert ops.literal(None) == "NULL" and ops.literal(True) == "true" and ops.literal(3) == "3"
    assert ops.literal(float("inf")) == "NULL"


def test_prune_keeps_the_retention_window():
    statements = ops.prune_statements()
    assert len(statements) == len(ops.TABLES)
    assert all(f"interval '{ops.RETENTION_DAYS} days'" in s for s in statements)


def test_grafana_reads_but_never_gets_write_grants():
    grants = ops.grafana_grant_statements(serving.SCHEMA, serving.DATA_ROLE) + ops.airflow_grant_statements()
    assert all(ops.GRAFANA_ROLE in g for g in grants)
    assert not any(word in g for g in grants for word in ("INSERT", "UPDATE", "DELETE", "ALL PRIVILEGES"))
    assert "GRANT SELECT ON public.task_instance TO grafana_ro" in grants
    assert not any("connection" in g or "variable" in g for g in grants)
