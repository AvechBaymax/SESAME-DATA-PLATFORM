"""Spark side of the serving database: write sensor_recent and compare it with Silver (JDBC).

Shared by jobs/sensor_stream.py (every micro-batch), jobs/gold_to_serving.py
(daily re-sync of sensor_recent from Silver) and jobs/evaluate_pipeline.py
(check `serving`). Table definitions and SQL text live in lakehouse.serving.
"""
from pyspark.sql import functions as F

from lakehouse import serving


def execute(spark, jdbc, statements):
    """Run SQL statements on the serving database through the driver's JVM (Spark has the JDBC jar)."""
    jvm = spark.sparkContext._jvm
    jvm.java.lang.Class.forName(jdbc["driver"])
    conn = jvm.java.sql.DriverManager.getConnection(jdbc["url"], jdbc["user"], jdbc["password"])
    try:
        statement = conn.createStatement()
        for sql in statements:
            statement.executeUpdate(sql)
    finally:
        conn.close()


def read(spark, jdbc, query):
    return (spark.read.format("jdbc").option("url", jdbc["url"]).option("query", query)
            .option("user", jdbc["user"]).option("password", jdbc["password"])
            .option("driver", jdbc["driver"]).load())


def upsert_recent(spark, readings, jdbc, stage=serving.SENSOR_STAGE, ensure_stage=False):
    """Copy readings into serving.sensor_recent: land them in `stage`, then INSERT ... ON CONFLICT DO NOTHING.

    Rows already in sensor_recent are left as they are, so the same readings can be
    sent again (a replayed micro-batch, a re-sync) without duplicates. Raises on
    any database error; the caller decides whether that stops the job.
    ensure_stage: create the stage table first (a database set up before it existed).
    """
    if ensure_stage:
        execute(spark, jdbc, [serving.stage_ddl(stage)])
    columns = serving.TABLES["sensor_recent"].column_names
    (readings.select(*columns).write.format("jdbc").mode("overwrite").option("truncate", "true")
     .option("url", jdbc["url"]).option("dbtable", stage).option("user", jdbc["user"])
     .option("password", jdbc["password"]).option("driver", jdbc["driver"]).save())
    execute(spark, jdbc, serving.recent_upsert_sql(stage))


def recent_window(readings):
    """The readings sensor_recent should hold: the last RECENT_DAYS before the newest one."""
    last = readings.agg(F.max("ts")).first()[0]
    if last is None:
        return readings.limit(0), None
    return readings.where(F.col("ts") >= F.lit(serving.recent_cutoff(last))), last


def compare_recent(spark, jdbc, readings):
    """Silver readings vs serving.sensor_recent over the window sensor_recent keeps.

    readings: a DataFrame of Silver readings (device_id, ts, ...).
    Returns {"window": [start, end], "silver_rows", "serving_rows", "gaps": {device: missing rows}}.
    The window ends at Silver's newest reading and starts RECENT_DAYS before the newest
    reading of either side, as rows older than that are pruned from sensor_recent on purpose.
    """
    last = readings.agg(F.max("ts")).first()[0]
    served = read(spark, jdbc, f"SELECT device_id, ts FROM {serving.SCHEMA}.sensor_recent").cache()
    try:
        served_last = served.agg(F.max("ts")).first()[0]
        if last is None:
            return {"window": None, "silver_rows": 0, "serving_rows": served.count(), "gaps": {}}
        start = serving.recent_cutoff(max(last, served_last) if served_last else last)

        def counts(df):
            rows = df.where((F.col("ts") >= F.lit(start)) & (F.col("ts") <= F.lit(last))).groupBy("device_id").count()
            return {r["device_id"]: r["count"] for r in rows.collect()}

        silver_counts, served_counts = counts(readings.select("device_id", "ts")), counts(served)
        return {"window": [str(start), str(last)], "silver_rows": sum(silver_counts.values()),
                "serving_rows": sum(served_counts.values()),
                "gaps": serving.recent_gaps(silver_counts, served_counts)}
    finally:
        served.unpersist()
