"""Sensor stream: Kafka -> Bronze -> Silver with Spark Structured Streaming.

Two streaming queries in one long-running application (the spark-streaming
service in docker-compose, not Airflow):

  1. bronze: Kafka topic sesame.sensor.raw -> lakehouse.bronze.sensor_raw
     Every message as received (key, partition, offset, headers, raw value).
     The Iceberg sink commits each micro-batch once, so a restart neither
     loses nor duplicates messages.
  2. silver: lakehouse.bronze.sensor_raw (read as a stream) -> foreachBatch:
       - parse the JSON and apply the rules in lakehouse.sensor.RULES, then
         check the device exists in silver.dim_device
       - valid readings  -> MERGE into silver.fact_sensor_reading on (device_id, ts),
                            so duplicates and replays are dropped
       - rejected        -> MERGE into silver.quarantine_sensor on (kafka_partition, kafka_offset)
       - unreadable ones -> also sent to the Kafka DLQ topic sesame.sensor.raw.dlq

Metrics for Grafana go to the Postgres schema ops (lakehouse.ops): one row per
Silver micro-batch with its counts and latency, and the progress of both queries
every PROGRESS_POLL_S seconds. Like serving.sensor_recent, a failed write is
logged and never stops the stream.

  spark-submit sensor_stream.py                      # runs until stopped
  spark-submit sensor_stream.py --trigger "20 seconds"
  spark-submit sensor_stream.py --available-now      # process what is in Kafka, then stop
"""
import argparse
import os
import sys
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse import ops, sensor, serving
from lakehouse.spark import create_or_evolve_table, ensure_namespace, get_spark
from lakehouse.tables import table

PROGRESS_POLL_S = 30   # how often the query progress is copied to ops.stream_progress
BRONZE = table("bronze", sensor.BRONZE_TABLE)
READINGS = table("silver", sensor.READING_TABLE)
QUARANTINE = table("silver", sensor.QUARANTINE_TABLE)
DEVICES = table("silver", "dim_device")


def ensure_tables(spark):
    ensure_namespace(spark, "bronze")
    ensure_namespace(spark, "silver")
    create_or_evolve_table(spark, BRONZE, sensor.BRONZE_DDL, sensor.BRONZE_PARTITION)
    create_or_evolve_table(spark, READINGS, sensor.READING_DDL, sensor.READING_PARTITION)
    create_or_evolve_table(spark, QUARANTINE, sensor.QUARANTINE_DDL)


# ---- query 1: Kafka -> Bronze --------------------------------------------------------------

def kafka_to_bronze_rows(kafka_df):
    """Kafka source rows -> Bronze columns (nothing parsed, nothing dropped)."""
    headers = F.map_from_entries(F.transform(
        F.coalesce(F.col("headers"), F.array()),
        lambda h: F.struct(h["key"], h["value"].cast("string"))))
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        headers.alias("headers"),
        F.col("value").cast("string").alias("value"),
        F.current_timestamp().alias("_ingested_at"),
    )


def start_bronze(spark, args):
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.broker)
             .option("subscribe", args.topic)
             .option("startingOffsets", "earliest")
             .option("includeHeaders", "true")
             .option("failOnDataLoss", "false")
             .option("maxOffsetsPerTrigger", args.max_offsets)
             .load())
    writer = (kafka_to_bronze_rows(kafka).writeStream.format("iceberg").outputMode("append")
              .queryName("sensor_bronze")
              .option("checkpointLocation", f"{args.checkpoint_dir}/sensor_raw"))
    return trigger(writer, args).toTable(BRONZE)


# ---- query 2: Bronze -> Silver ---------------------------------------------------------------

def parse(bronze_df):
    """Bronze rows + parsed message `m` (NULL when the value is not valid JSON) and `ts`."""
    valid_json = F.get_json_object("value", "$").isNotNull()
    m = F.when(valid_json, F.from_json("value", sensor.MESSAGE_SCHEMA))
    return (bronze_df.withColumn("m", m)
            .withColumn("ts", F.timestamp_seconds(F.col("m.timestamp")))
            .withColumn("mock_fault", F.col("headers")[sensor.FAULT_HEADER]))


def classify(spark, bronze_df, devices_df=None):
    """Split a Bronze batch into (readings, rejected).

    readings: Silver columns, one row per (device_id, ts) in the batch.
    rejected: quarantine columns, with the first rule each message broke.
    devices_df (one column device_id): known devices; None skips that check.
    """
    df = parse(bronze_df).withColumn("dq_rule", F.expr(sensor.rule_case_sql())) \
                         .withColumn("dq_detail", F.expr(sensor.detail_case_sql()))
    if devices_df is not None:
        known = devices_df.select(F.col("device_id").alias("_known_device")).distinct()
        df = (df.join(known, F.col("m.device_id") == F.col("_known_device"), "left")
                .withColumn("dq_detail", F.when(F.col("dq_rule").isNull() & F.col("_known_device").isNull(),
                                                F.col("m.device_id")).otherwise(F.col("dq_detail")))
                .withColumn("dq_rule", F.when(F.col("dq_rule").isNull() & F.col("_known_device").isNull(),
                                              F.lit(sensor.KNOWN_DEVICE_RULE)).otherwise(F.col("dq_rule")))
                .drop("_known_device"))

    fields = [F.col(f"m.{path}").cast(kind).alias(column)
              for column, (kind, path) in sensor.READING_FIELDS.items()]
    first_arrival = Window.partitionBy(*sensor.READING_KEYS).orderBy("kafka_partition", "kafka_offset")
    readings = (df.where("dq_rule IS NULL")
                  .select(*fields, "ts", "kafka_partition", "kafka_offset")
                  .withColumn("_rn", F.row_number().over(first_arrival))
                  .where("_rn = 1").drop("_rn")              # duplicates: the first message wins
                  .withColumn("_updated_at", F.current_timestamp()))
    readings = readings.select(*[c.split(" ")[0] for c in sensor.READING_DDL.split(", ")])
    rejected = (df.where("dq_rule IS NOT NULL")
                  .select("kafka_partition", "kafka_offset", F.col("m.device_id").alias("device_id"), "ts",
                          F.col("value").alias("raw_value"), "dq_rule", "dq_detail", "mock_fault",
                          F.current_timestamp().alias("quarantined_at")))
    return readings, rejected


def merge_new(spark, df, target, keys, view):
    """Insert rows whose key is not in the table yet (replays and duplicates are skipped)."""
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"MERGE INTO {target} t USING {view} s ON {on} WHEN NOT MATCHED THEN INSERT *")


def send_to_dlq(rejected, broker, topic):
    rows = rejected.where(F.col("dq_rule").isin(sensor.dlq_rules()))
    if rows.isEmpty():
        return 0
    (rows.select(F.col("device_id").cast("string").alias("key"),
                 F.col("raw_value").alias("value"),
                 F.array(F.struct(F.lit("x-dq-rule").alias("key"),
                                  F.col("dq_rule").cast("binary").alias("value")),
                         F.struct(F.lit("x-source-offset").alias("key"),
                                  F.concat_ws("/", "kafka_partition", "kafka_offset")
                                   .cast("binary").alias("value"))).alias("headers"))
         .write.format("kafka").option("kafka.bootstrap.servers", broker).option("topic", topic).save())
    return rows.count()


def execute_sql(spark, jdbc, statements):
    """Run SQL statements on the serving Postgres through the driver's JDBC (no extra Python package)."""
    jvm = spark.sparkContext._jvm
    jvm.java.lang.Class.forName(jdbc["driver"])
    conn = jvm.java.sql.DriverManager.getConnection(jdbc["url"], jdbc["user"], jdbc["password"])
    try:
        statement = conn.createStatement()
        for query in statements:
            statement.executeUpdate(query)
    finally:
        conn.close()


def write_recent(spark, readings, jdbc):
    """Copy the batch's readings to serving.sensor_recent for the web app (last 7 days of data).

    The batch lands in a stage table, then one INSERT ... ON CONFLICT DO NOTHING
    moves it, so a replayed batch adds nothing. Postgres being down must not stop
    the lakehouse stream, so a failure is logged and the batch goes on.
    """
    if jdbc is None:
        return "serving off"
    columns = serving.TABLES["sensor_recent"].column_names
    try:
        (readings.select(*columns).write.format("jdbc").mode("overwrite").option("truncate", "true")
         .option("url", jdbc["url"]).option("dbtable", serving.SENSOR_STAGE).option("user", jdbc["user"])
         .option("password", jdbc["password"]).option("driver", jdbc["driver"]).save())
        execute_sql(spark, jdbc, serving.recent_upsert_sql())
        return "serving updated"
    except Exception as exc:  # noqa: BLE001 - serving is a copy; keep the stream going
        print(f"[sensor_silver] serving.sensor_recent not updated: {exc}")
        return "serving failed"


# ---- metrics for Grafana (lakehouse.ops) -----------------------------------------------------

def batch_times(batch_df):
    """Kafka timestamps of a Bronze batch, as epoch seconds, for the latency metrics.

    Returns min / max Kafka time, the 5th and 50th percentile of the Kafka time and
    the 50th / 95th percentile of the Bronze delay (_ingested_at - Kafka time).
    The Silver delay is computed later from the end of the batch: its 95th
    percentile is (end - 5th percentile of the Kafka time).
    """
    kafka = F.col("kafka_ts").cast("double")
    row = batch_df.agg(
        F.min(kafka).alias("kafka_min"), F.max(kafka).alias("kafka_max"),
        F.percentile_approx(kafka, [0.05, 0.5], 1000).alias("kafka_q"),
        F.percentile_approx(F.col("_ingested_at").cast("double") - kafka, [0.5, 0.95], 1000).alias("bronze_q"),
    ).first()
    return row.asDict() if row else {}


def batch_stats(times, finished, **counts):
    """stream_batch columns of one micro-batch (times from batch_times, finished = epoch seconds)."""
    kafka_q = times.get("kafka_q") or [None, None]
    bronze_q = times.get("bronze_q") or [None, None]

    def since(value):
        return None if value is None else max(finished - value, 0.0)

    return dict(counts, kafka_ts_min=times.get("kafka_min"), kafka_ts_max=times.get("kafka_max"),
                bronze_latency_p50_s=bronze_q[0], bronze_latency_p95_s=bronze_q[1],
                silver_latency_p50_s=since(kafka_q[1]), silver_latency_p95_s=since(kafka_q[0]),
                silver_latency_max_s=since(times.get("kafka_min")))


def write_ops(spark, jdbc, statements, what):
    """Write metrics; like serving, a failure is logged and never stops the stream."""
    if jdbc is None or not statements:
        return
    try:
        execute_sql(spark, jdbc, statements)
    except Exception as exc:  # noqa: BLE001 - metrics only
        print(f"[sensor_stream] {what} not written to {ops.SCHEMA}: {exc}")


class ProgressRecorder:
    """Copies StreamingQueryProgress of the stream queries to ops.stream_progress."""

    def __init__(self, spark, queries, jdbc):
        self.spark, self.queries, self.jdbc = spark, queries, jdbc
        self.last = {}           # query name -> timestamp of the last progress written
        self.pruned = 0.0

    def record(self):
        statements = []
        for query in self.queries:
            for progress in query.recentProgress:
                row = ops.progress_row(query.name, progress)
                if row and row["progress_ts"] > self.last.get(query.name, ""):
                    statements.append(ops.progress_statement(row))
                    self.last[query.name] = row["progress_ts"]
        if time.monotonic() - self.pruned > 3600:
            statements += ops.prune_statements()
            self.pruned = time.monotonic()
        write_ops(self.spark, self.jdbc, statements, "stream progress")


def process_batch(args):
    def handle(batch_df, batch_id):
        # foreachBatch runs on a cloned session: temp views must live in that one
        spark = batch_df.sparkSession
        started = time.monotonic()
        devices = spark.table(DEVICES).select("device_id") if spark.catalog.tableExists(DEVICES) else None
        if devices is None:
            print(f"[sensor_silver] batch {batch_id}: {DEVICES} not built yet, device check skipped")
        batch_df.persist()
        jdbc = serving.jdbc_settings()
        times = batch_times(batch_df)
        readings, rejected = classify(spark, batch_df, devices)
        readings.persist()
        rejected.persist()
        merge_new(spark, readings, READINGS, sensor.READING_KEYS, "sensor_readings_batch")
        merge_new(spark, rejected, QUARANTINE, sensor.QUARANTINE_KEYS, "sensor_quarantine_batch")
        dlq = send_to_dlq(rejected, args.broker, args.dlq_topic)
        recent = write_recent(spark, readings, jdbc)
        by_rule = {r["dq_rule"]: r["count"] for r in rejected.groupBy("dq_rule").count().collect()}
        messages, accepted = batch_df.count(), readings.count()
        duration = time.monotonic() - started
        print(f"[sensor_silver] batch {batch_id}: {messages} message(s), "
              f"{accepted} reading(s), {sum(by_rule.values())} quarantined {by_rule}, "
              f"{dlq} to DLQ, {recent}, {duration:.1f} s")
        finished = time.time()
        stats = batch_stats(times, finished, messages=messages, readings=accepted,
                            quarantined=sum(by_rule.values()), sent_to_dlq=dlq,
                            duration_s=round(duration, 3), serving_status=recent)
        write_ops(spark, jdbc, ops.batch_statements(finished, batch_id, stats, by_rule), "batch metrics")
        for df in (readings, rejected, batch_df):
            df.unpersist()
    return handle


def start_silver(spark, args):
    bronze = (spark.readStream.format("iceberg")
              .option("streaming-skip-delete-snapshots", "true")
              .option("streaming-skip-overwrite-snapshots", "true")
              .load(BRONZE))
    writer = (bronze.writeStream.queryName("sensor_silver")
              .option("checkpointLocation", f"{args.checkpoint_dir}/fact_sensor_reading")
              .foreachBatch(process_batch(args)))
    return trigger(writer, args).start()


def trigger(writer, args):
    return writer.trigger(availableNow=True) if args.available_now else \
        writer.trigger(processingTime=args.trigger)


def main(argv=None):
    ap = argparse.ArgumentParser(description="Kafka sensor stream -> Bronze -> Silver")
    ap.add_argument("--broker", default=os.getenv("KAFKA_BROKER", "kafka:29092"))
    ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_SENSOR_RAW", "sesame.sensor.raw"))
    ap.add_argument("--dlq-topic", default=os.getenv("KAFKA_TOPIC_SENSOR_DLQ", "sesame.sensor.raw.dlq"))
    ap.add_argument("--checkpoint-dir", default=os.getenv("SENSOR_CHECKPOINT_DIR", "/opt/spark/checkpoints"))
    ap.add_argument("--trigger", default=os.getenv("SENSOR_TRIGGER", "1 minute"),
                    help='micro-batch interval, e.g. "20 seconds" (env SENSOR_TRIGGER)')
    ap.add_argument("--max-offsets", type=int, default=50000, help="Kafka messages per Bronze batch")
    ap.add_argument("--available-now", action="store_true",
                    help="process what is available, then stop (catch-up run)")
    args = ap.parse_args(argv)

    spark = get_spark("sensor-stream")
    ensure_tables(spark)
    bronze = start_bronze(spark, args)
    if args.available_now:
        bronze.awaitTermination()  # Silver then sees every Bronze snapshot written by this run
    silver = start_silver(spark, args)
    recorder = ProgressRecorder(spark, (bronze, silver), serving.jdbc_settings())
    if args.available_now:
        silver.awaitTermination()
    else:
        # Wake up every PROGRESS_POLL_S to copy the query progress to ops.stream_progress
        while not spark.streams.awaitAnyTermination(PROGRESS_POLL_S):
            recorder.record()
    recorder.record()
    for query in (bronze, silver):
        if query.exception():
            raise query.exception()


if __name__ == "__main__":
    sys.exit(main())
