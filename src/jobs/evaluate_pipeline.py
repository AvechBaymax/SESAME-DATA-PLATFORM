"""Evaluate the pipeline from what it wrote: data quality, completeness, latency, Gold, alerts.

Reads the lakehouse (and the Kafka topic), scores it with benchmarks.evaluation
and prints one section per check, then a last line `EVAL_JSON {...}` with every
number (for the report). Nothing is written.

  spark-submit evaluate_pipeline.py                          # every check, all data
  spark-submit evaluate_pipeline.py dq latency --since "2026-12-01 10:00:00"
  spark-submit evaluate_pipeline.py alerts

Checks (docs/evaluation.md):
  dq            injected faults (Kafka header x-mock-fault) vs where each message ended up
  completeness  Kafka offsets -> Bronze -> Silver / quarantine: nothing lost, nothing twice
  latency       Kafka -> Bronze and Kafka -> Silver delay per message, and throughput
  gold          invariants of the water balance and consistency between the Gold tables
  alerts        alerts vs the incidents of mock_iot.scenarios (--scenario demo)
  serving       serving.sensor_recent holds every Silver reading of its 7-day window
                (needs SERVING_JDBC_URL, as in the spark-master and spark-streaming containers)

--since / --until (UTC, on the Kafka timestamp) limit dq and latency to one run.
"""
import argparse
import json
import os
import sys

from benchmarks import evaluation as ev
from lakehouse import sensor, serving, serving_jdbc
from lakehouse.spark import get_spark, table_exists
from lakehouse.tables import table

BRONZE = table("bronze", sensor.BRONZE_TABLE)
READINGS = table("silver", sensor.READING_TABLE)
QUARANTINE = table("silver", sensor.QUARANTINE_TABLE)
CHECKS = ("dq", "completeness", "latency", "gold", "alerts", "serving")


def window(args, column="b.kafka_ts"):
    cond = []
    if args.since:
        cond.append(f"{column} >= timestamp'{args.since}'")
    if args.until:
        cond.append(f"{column} < timestamp'{args.until}'")
    return " AND ".join(cond) or "true"


def message_outcomes(spark, args):
    """One row per Bronze message in the window: fault, outcome, rule, times."""
    return spark.sql(f"""
        WITH b AS (
          SELECT kafka_partition, kafka_offset, kafka_ts, _ingested_at,
                 headers['{sensor.FAULT_HEADER}'] AS fault,
                 get_json_object(value, '$.device_id') AS device_id,
                 timestamp_seconds(CAST(get_json_object(value, '$.timestamp') AS BIGINT)) AS ts
          FROM {BRONZE} b WHERE {window(args)}
        ),
        keys AS (SELECT DISTINCT device_id, ts FROM {READINGS})
        SELECT b.*, s._updated_at AS silver_at, q.quarantined_at, q.dq_rule,
               CASE WHEN s.kafka_offset IS NOT NULL THEN 'accepted'
                    WHEN q.kafka_offset IS NOT NULL THEN 'quarantined'
                    WHEN k.device_id IS NOT NULL THEN 'deduplicated'
                    ELSE 'lost' END AS outcome
        FROM b
        LEFT JOIN {READINGS} s ON s.kafka_partition = b.kafka_partition AND s.kafka_offset = b.kafka_offset
        LEFT JOIN {QUARANTINE} q ON q.kafka_partition = b.kafka_partition AND q.kafka_offset = b.kafka_offset
        LEFT JOIN keys k ON k.device_id = b.device_id AND k.ts = b.ts""")


# ---- checks ---------------------------------------------------------------------------------
def check_dq(spark, args, outcomes):
    rows = [(r["fault"], r["outcome"], r["dq_rule"], r["n"]) for r in
            outcomes.groupBy("fault", "outcome", "dq_rule").count().withColumnRenamed("count", "n").collect()]
    report = ev.dq_report(rows)
    section("Data quality: injected faults vs outcome")
    table_print(["fault", "total"] + list(ev.OUTCOMES) + ["as expected %"],
                [[f, e["total"]] + [e[o] for o in ev.OUTCOMES] + [e["as_expected_pct"]]
                 for f, e in report["by_fault"].items()])
    d = report["detection"]
    print(f"\nInvalid messages (malformed, missing_field, out_of_range) -> quarantine:\n"
          f"  TP {d['tp']}  FP {d['fp']}  FN {d['fn']}  TN {d['tn']}\n"
          f"  precision {d['precision']}  recall {d['recall']}  F1 {d['f1']}  "
          f"false-positive rate {d['false_positive_rate']}")
    rules = [(r["fault"] or "clean", r["dq_rule"], r["n"]) for r in
             outcomes.where("outcome = 'quarantined'").groupBy("fault", "dq_rule").count()
             .withColumnRenamed("count", "n").orderBy("fault", "dq_rule").collect()]
    print("\nQuarantine rule per fault:")
    table_print(["fault", "dq_rule", "messages"], rules)
    report["rules"] = rules
    return report


def kafka_end_offsets(spark, args):
    try:
        df = (spark.read.format("kafka").option("kafka.bootstrap.servers", args.broker)
              .option("subscribe", args.topic).option("startingOffsets", "earliest")
              .option("endingOffsets", "latest").load())
        return {r["partition"]: r["end"] for r in df.groupBy("partition").agg({"offset": "max"})
                .withColumnRenamed("max(offset)", "end").collect()}
    except Exception as exc:  # noqa: BLE001 - Kafka down only blanks this column
        print(f"(Kafka not readable: {exc.__class__.__name__}; offsets not compared)")
        return {}


def check_completeness(spark, args, all_outcomes):
    ends = kafka_end_offsets(spark, args)
    parts = [(r["kafka_partition"], r["rows"], r["distinct_offsets"], r["max_offset"],
              None if r["kafka_partition"] not in ends else ends[r["kafka_partition"]] + 1)
             for r in spark.sql(f"""
                SELECT kafka_partition, count(*) AS rows, count(DISTINCT kafka_offset) AS distinct_offsets,
                       max(kafka_offset) AS max_offset FROM {BRONZE} GROUP BY 1 ORDER BY 1""").collect()]
    counts = {r["outcome"]: r["count"] for r in all_outcomes.groupBy("outcome").count().collect()}
    s = spark.sql(f"SELECT count(*) AS n, count(DISTINCT device_id, ts) AS k FROM {READINGS}").first()
    report = ev.completeness_report(parts, counts, s["n"], s["k"])
    section("Completeness: Kafka -> Bronze -> Silver / quarantine")
    table_print(["partition", "bronze rows", "duplicates", "offset gaps", "kafka end offset", "behind kafka"],
                [[p["partition"], p["bronze_rows"], p["duplicates"], p["gaps"], p["kafka_end_offset"],
                  p["behind_kafka"]] for p in report["partitions"]])
    print(f"\nEvery Bronze message: {report['outcomes']}")
    print(f"Silver rows {report['silver_rows']}, duplicate (device_id, ts) keys {report['silver_duplicate_keys']}")
    print(f"=> {'OK: nothing lost, nothing written twice' if report['ok'] else 'CHECK: see the numbers above'}")
    if report["outcomes"]["lost"]:
        print("   ('lost' messages are often just not processed yet: wait for the next micro-batch and re-run)")
    return report


def check_latency(spark, outcomes):
    stats = outcomes.selectExpr(
        "(unix_millis(_ingested_at) - unix_millis(kafka_ts)) / 1000.0 AS bronze_s",
        "(unix_millis(coalesce(silver_at, quarantined_at)) - unix_millis(kafka_ts)) / 1000.0 AS silver_s",
        "kafka_ts", "_ingested_at", "coalesce(silver_at, quarantined_at) AS done_at")
    stats.createOrReplaceTempView("eval_latency")
    lat = {}
    for col in ("bronze_s", "silver_s"):
        r = spark.sql(f"""SELECT count({col}) n, avg({col}) mean,
                                 percentile_approx({col}, array(0.5, 0.95, 0.99), 10000) p, max({col}) mx
                          FROM eval_latency""").first()
        lat[col] = {"n": r["n"]} if not r["n"] else {
            "n": r["n"], "mean": round(r["mean"], 2), "p50": round(r["p"][0], 2), "p95": round(r["p"][1], 2),
            "p99": round(r["p"][2], 2), "max": round(r["mx"], 2)}
    t = spark.sql("""SELECT count(*) n, min(kafka_ts) first_sent, max(kafka_ts) last_sent,
                            max(_ingested_at) last_bronze, max(done_at) last_silver FROM eval_latency""").first()
    span = lambda a, b: None if a is None or b is None else round((b - a).total_seconds(), 1)  # noqa: E731
    send_s, total_s = span(t["first_sent"], t["last_sent"]), span(t["first_sent"], t["last_silver"])
    thr = {"messages": t["n"], "first_sent": str(t["first_sent"]), "send_seconds": send_s,
           "bronze_done_seconds": span(t["first_sent"], t["last_bronze"]), "silver_done_seconds": total_s,
           "end_to_end_msgs_per_s": None if not total_s else round(t["n"] / total_s, 1)}
    section("Latency (seconds from Kafka to the table) and throughput")
    table_print(["path", "n", "mean", "p50", "p95", "p99", "max"],
                [[k] + [v.get(c) for c in ("n", "mean", "p50", "p95", "p99", "max")] for k, v in lat.items()])
    print(f"\n{t['n']} message(s): sent over {send_s} s, all in Bronze after {thr['bronze_done_seconds']} s, "
          f"in Silver/quarantine after {total_s} s => {thr['end_to_end_msgs_per_s']} msg/s end to end")
    return {"latency": lat, "throughput": thr}


GOLD_INVARIANTS = [
    ("one row per season and day", "SELECT count(*) - count(DISTINCT season_id, date) FROM {f}"),
    ("no missing day inside a season",
     "SELECT coalesce(sum(datediff(mx, mn) + 1 - n), 0) FROM "
     "(SELECT season_id, min(date) mn, max(date) mx, count(*) n FROM {f} GROUP BY season_id)"),
    ("0 <= depletion <= TAW", "SELECT count(*) FROM {f} WHERE depletion_mm < -1e-6 OR depletion_mm > taw_mm + 1e-6"),
    ("RAW <= TAW", "SELECT count(*) FROM {f} WHERE raw_mm > taw_mm + 1e-6"),
    ("0 <= Ks <= 1", "SELECT count(*) FROM {f} WHERE ks < 0 OR ks > 1"),
    ("ETa <= ETc", "SELECT count(*) FROM {f} WHERE eta_mm > etc_mm + 1e-6"),
    ("0 <= Kc <= 2", "SELECT count(*) FROM {f} WHERE kc < 0 OR kc > 2"),
    ("ET0 plausible (0-12 mm/day)", "SELECT count(*) FROM {f} WHERE et0_mm < 0 OR et0_mm > 12"),
    ("effective rain <= rain", "SELECT count(*) FROM {f} WHERE effective_precip_mm > precip_mm + 1e-6"),
    ("season ETc total = sum of days",
     "SELECT count(*) FROM {s} s JOIN (SELECT season_id, sum(etc_mm) t FROM {f} GROUP BY 1) d USING (season_id) "
     "WHERE abs(s.etc_total_mm - d.t) > 0.5"),
    ("season rain total = sum of days",
     "SELECT count(*) FROM {s} s JOIN (SELECT season_id, sum(precip_mm) t FROM {f} GROUP BY 1) d USING (season_id) "
     "WHERE abs(s.precip_total_mm - d.t) > 0.5"),
]


def check_gold(spark):
    f, s = table("gold", "feat_season_daily"), table("gold", "agg_season_summary")
    if not table_exists(spark, f):
        print("gold.feat_season_daily does not exist: run gold_build first")
        return {}
    rows = [(name, spark.sql(sql.format(f=f, s=s)).first()[0]) for name, sql in GOLD_INVARIANTS]
    section("Gold: water-balance invariants (rows breaking each rule)")
    table_print(["rule", "violations"], rows)
    seasons = [r.asDict() for r in spark.sql(f"""
        SELECT season_id, days, round(etc_total_mm, 1) etc_mm, round(eta_total_mm, 1) eta_mm,
               round(eta_etc_ratio, 3) eta_etc, round(precip_total_mm, 1) rain_mm,
               round(irrigation_total_mm, 1) irrigation_mm, water_stress_days, waterlog_days
        FROM {s} ORDER BY season_id""").collect()]
    print("\nSeason totals:")
    table_print(list(seasons[0]) if seasons else [], [list(r.values()) for r in seasons])
    return {"invariants": dict(rows), "ok": all(v == 0 for _, v in rows), "seasons": seasons}


def check_alerts(spark):
    from mock_iot.scenarios import demo_incidents

    t = table("gold", "alert_event")
    if not table_exists(spark, t):
        print("gold.alert_event does not exist: run gold_build first")
        return {}
    alerts = [r.asDict() for r in spark.table(t).select(
        "alert_id", "farm_id", "device_id", "rule", "severity", "start_date", "end_date", "days").collect()]
    report = ev.match_alerts(demo_incidents(), alerts)
    section("Alerts vs the scripted incidents (--scenario demo)")
    table_print(["incident", "farm", "from", "to", "detected", "rules", "delay (days)"],
                [[i["kind"], i["farm_id"], i["start"], i["end"], i["detected"], ",".join(i["rules"]),
                  i["delay_days"]] for i in report["incidents"]])
    print(f"\nDetected {report['detected']}/{len(report['incidents'])} incidents (recall {report['recall']})")
    print("Other field alerts (not tied to a scripted incident):")
    table_print(["farm", "rule", "severity", "from", "to"],
                [[a["farm_id"], a["rule"], a["severity"], a["start_date"], a["end_date"]]
                 for a in sorted(report["other_field_alerts"], key=lambda a: (a["farm_id"], a["start_date"]))])
    print(f"Field alerts on the control farm(s): {len(report['control_farm_alerts'])}")
    by = {}
    for a in alerts:
        by.setdefault(a["severity"], 0)
        by[a["severity"]] += 1
    report["by_severity"] = by
    report["total_alerts"] = len(alerts)
    print(f"All alerts: {len(alerts)} {by}")
    return report


def check_serving(spark):
    jdbc = serving.jdbc_settings()
    if jdbc is None:
        print("SERVING_JDBC_URL is not set: serving check skipped")
        return {}
    if not table_exists(spark, READINGS):
        print(f"{READINGS} does not exist: is the sensor stream running?")
        return {}
    report = serving_jdbc.compare_recent(spark, jdbc, spark.table(READINGS))
    report["ok"] = not report["gaps"]
    section("Serving: sensor_recent vs Silver (readings missing from the 7-day window)")
    window = report["window"] or ["", ""]
    print(f"window {window[0]} .. {window[1]}: {report['silver_rows']} Silver reading(s), "
          f"{report['serving_rows']} in sensor_recent")
    table_print(["device", "missing"], sorted(report["gaps"].items()))
    if report["gaps"]:
        print("   re-run serving_export (or jobs/gold_to_serving.py) to copy them from Silver")
    return report


# ---- output ---------------------------------------------------------------------------------
def section(title):
    print(f"\n=== {title} ===")


def table_print(header, rows):
    rows = [["" if v is None else str(v) for v in r] for r in rows]
    if not header:
        return
    widths = [max(len(str(h)), *(len(r[i]) for r in rows)) if rows else len(str(h)) for i, h in enumerate(header)]
    print("  ".join(str(h).ljust(w) for h, w in zip(header, widths)))
    for r in rows:
        print("  ".join(v.ljust(w) for v, w in zip(r, widths)))


def main(argv=None):
    ap = argparse.ArgumentParser(description="Evaluate the pipeline (read-only)")
    ap.add_argument("checks", nargs="*", metavar="check", help=f"any of {', '.join(CHECKS)} (default: all)")
    ap.add_argument("--since", help="UTC start of the run, e.g. '2026-12-01 10:00:00' (dq, latency)")
    ap.add_argument("--until", help="UTC end of the run (dq, latency)")
    ap.add_argument("--broker", default=os.getenv("KAFKA_BROKER", "kafka:29092"))
    ap.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_SENSOR_RAW", "sesame.sensor.raw"))
    args = ap.parse_args(argv)
    unknown = set(args.checks) - set(CHECKS) - {"all"}
    if unknown:
        ap.error(f"unknown check(s): {', '.join(sorted(unknown))}; choose from {', '.join(CHECKS)}")
    checks = CHECKS if not args.checks or "all" in args.checks else args.checks

    spark = get_spark("evaluate-pipeline")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    report = {"since": args.since, "until": args.until}
    try:
        stream_checks = {"dq", "completeness", "latency"} & set(checks)
        if stream_checks and not table_exists(spark, BRONZE):
            print(f"{BRONZE} does not exist: is the sensor stream running?")
            stream_checks = set()
        if stream_checks & {"dq", "latency"}:
            outcomes = message_outcomes(spark, args).cache()
        if "dq" in stream_checks:
            report["dq"] = check_dq(spark, args, outcomes)
        if "completeness" in stream_checks:
            everything = message_outcomes(spark, argparse.Namespace(since=None, until=None))
            report["completeness"] = check_completeness(spark, args, everything)
        if "latency" in stream_checks:
            report.update(check_latency(spark, outcomes))
        if "gold" in checks:
            report["gold"] = check_gold(spark)
        if "alerts" in checks:
            report["alerts"] = check_alerts(spark)
        if "serving" in checks:
            report["serving"] = check_serving(spark)
    finally:
        spark.stop()
    print("\nEVAL_JSON " + json.dumps(report, default=str))


if __name__ == "__main__":
    sys.exit(main())
