"""What the pipeline should do, and how well it did it: plain Python, no Spark.

jobs/evaluate_pipeline.py collects counts from the lakehouse and hands them to
these functions, so the scoring rules are unit tested (tests/test_evaluation.py).
"""
import math
import re
from datetime import date, timedelta

# ---- sensor data quality ------------------------------------------------------------------
# What the stream may do with one message, by the fault the simulator injected
# (Kafka header x-mock-fault; None = a clean reading). A "late" message carries a
# time two hours back, so it lands on a reading the device already sent: keeping
# the first one (deduplicated) is right, and so is accepting it when that slot was empty.
EXPECTED_OUTCOMES = {
    None: {"accepted"},
    "malformed": {"quarantined"},
    "missing_field": {"quarantined"},
    "out_of_range": {"quarantined"},
    "duplicate": {"deduplicated"},
    "late": {"accepted", "deduplicated"},
}
# The rule that should catch each invalid message (prefix of lakehouse.sensor.RULES names)
EXPECTED_RULES = {
    "malformed": ("valid_json",),
    "missing_field": ("required_fields",),
    "out_of_range": ("vwc_pct", "rh_pct", "air_temp_c", "water_potential_kpa", "battery_pct"),
}
INVALID_FAULTS = tuple(EXPECTED_RULES)
OUTCOMES = ("accepted", "quarantined", "deduplicated", "lost")


def fault_name(fault):
    return fault or "clean"


def rule_matches(fault, rule):
    expected = EXPECTED_RULES.get(fault)
    return expected is None or (rule is not None and rule.startswith(expected))


def dq_report(rows):
    """Score the stream from (fault, outcome, dq_rule, count) rows.

    Returns {"by_fault": {fault: {...}}, "detection": {...}}: per fault the outcome
    counts and the share handled as expected; detection treats malformed /
    missing_field / out_of_range as the positives and "quarantined" as the
    prediction (precision, recall, F1, false-positive rate).
    """
    by_fault = {}
    tp = fp = fn = tn = 0
    for fault, outcome, rule, count in rows:
        name = fault_name(fault)
        entry = by_fault.setdefault(name, {"total": 0, **{o: 0 for o in OUTCOMES}, "as_expected": 0})
        entry["total"] += count
        entry[outcome] = entry.get(outcome, 0) + count
        if outcome in EXPECTED_OUTCOMES.get(fault, set()) and (outcome != "quarantined" or rule_matches(fault, rule)):
            entry["as_expected"] += count
        flagged = outcome == "quarantined"
        if fault in INVALID_FAULTS:
            tp, fn = (tp + count, fn) if flagged else (tp, fn + count)
        elif outcome != "lost":
            fp, tn = (fp + count, tn) if flagged else (fp, tn + count)
    for entry in by_fault.values():
        entry["as_expected_pct"] = pct(entry["as_expected"], entry["total"])
    precision = ratio(tp, tp + fp)
    recall = ratio(tp, tp + fn)
    f1 = None if precision is None or recall is None or precision + recall == 0 else \
        round(2 * precision * recall / (precision + recall), 4)
    detection = {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": precision, "recall": recall,
                 "f1": f1, "false_positive_rate": ratio(fp, fp + tn)}
    return {"by_fault": dict(sorted(by_fault.items())), "detection": detection}


def ratio(a, b):
    return None if b == 0 else round(a / b, 4)


def pct(a, b):
    return None if b == 0 else round(100.0 * a / b, 2)


# ---- completeness -------------------------------------------------------------------------
def completeness_report(partitions, outcomes, silver_rows, silver_keys):
    """partitions: [(partition, bronze_rows, distinct_offsets, max_offset, kafka_end_offset)]
    outcomes: {outcome: count} for every Bronze message.

    Bronze must hold every Kafka offset once (no gap, no duplicate, not behind
    Kafka), and every Bronze message must end up somewhere (none "lost").
    """
    parts = []
    for partition, rows, distinct, max_offset, kafka_end in partitions:
        expected = 0 if max_offset is None else max_offset + 1
        parts.append({"partition": partition, "bronze_rows": rows, "duplicates": rows - distinct,
                      "gaps": expected - distinct, "kafka_end_offset": kafka_end,
                      "behind_kafka": None if kafka_end is None else kafka_end - expected})
    bronze = sum(p["bronze_rows"] for p in parts)
    report = {
        "bronze_rows": bronze,
        "bronze_duplicates": sum(p["duplicates"] for p in parts),
        "offset_gaps": sum(p["gaps"] for p in parts),
        "behind_kafka": sum(p["behind_kafka"] or 0 for p in parts),
        "outcomes": {o: outcomes.get(o, 0) for o in OUTCOMES},
        "silver_rows": silver_rows,
        "silver_duplicate_keys": silver_rows - silver_keys,
        "partitions": parts,
    }
    report["ok"] = (report["bronze_duplicates"] == 0 and report["offset_gaps"] == 0
                    and report["behind_kafka"] == 0 and report["outcomes"]["lost"] == 0
                    and report["silver_duplicate_keys"] == 0)
    return report


# ---- latency and throughput ---------------------------------------------------------------
def percentile(values, q):
    """Nearest-rank percentile (q in 0..100) of a list; None when empty."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100.0 * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def summarize(values, digits=2):
    if not values:
        return {"n": 0}
    return {"n": len(values), "mean": round(sum(values) / len(values), digits),
            **{f"p{q}": round(percentile(values, q), digits) for q in (50, 95, 99)},
            "max": round(max(values), digits)}


STREAM_LOG = re.compile(r"\[sensor_silver\] batch (\d+): (\d+) message\(s\), (\d+) reading\(s\), "
                        r"(\d+) quarantined .*?, (\d+) to DLQ, .*?, ([\d.]+) s")


def parse_stream_log(lines):
    """Micro-batches from the spark-streaming log: [{batch, messages, readings, quarantined, dlq, seconds}]."""
    batches = []
    for line in lines:
        m = STREAM_LOG.search(line)
        if m:
            b, msgs, readings, quarantined, dlq, seconds = m.groups()
            batches.append({"batch": int(b), "messages": int(msgs), "readings": int(readings),
                            "quarantined": int(quarantined), "dlq": int(dlq), "seconds": float(seconds)})
    return batches


def stream_log_report(batches, min_messages=1):
    """Throughput of the Silver micro-batches (only batches with >= min_messages)."""
    busy = [b for b in batches if b["messages"] >= min_messages]
    messages = sum(b["messages"] for b in busy)
    seconds = sum(b["seconds"] for b in busy)
    return {"batches": len(busy), "messages": messages, "busy_seconds": round(seconds, 1),
            "messages_per_second": None if seconds == 0 else round(messages / seconds, 1),
            "batch_seconds": summarize([b["seconds"] for b in busy], 1),
            "largest_batch": max((b["messages"] for b in busy), default=0)}


# ---- alerts against the scripted incidents ------------------------------------------------
# Rules that should fire for each incident of mock_iot.scenarios
INCIDENT_RULES = {
    "pump_failure": ("drought_flowering", "water_stress"),
    "storm": ("heavy_rain_flowering", "waterlogging"),
    "sensor_outage": ("low_sensor_coverage",),
}
REMINDER_RULES = ("operation_due", "operation_overdue")   # calendar reminders, not field problems
DETECTION_WINDOW_DAYS = 7    # an alert may start up to a week after the incident (stress builds up)


def match_alerts(incidents, alerts, window_days=DETECTION_WINDOW_DAYS):
    """incidents: objects with kind, farm_id, start, end, device_id;
    alerts: dicts with alert_id, farm_id, device_id, rule, severity, start_date, end_date.

    Returns per incident the matching alerts and the delay (days from the incident's
    start to the first alert), and the field alerts that match no incident.
    """
    used = set()
    results = []
    for inc in incidents:
        rules = INCIDENT_RULES[inc.kind]
        last = inc.end + timedelta(days=window_days)
        hits = [a for a in alerts
                if a["farm_id"] == inc.farm_id and a["rule"] in rules
                and a["start_date"] <= last and a["end_date"] >= inc.start
                and (not inc.device_id or not a.get("device_id") or a["device_id"] == inc.device_id)]
        used.update(a["alert_id"] for a in hits)
        first = min((a["start_date"] for a in hits), default=None)
        results.append({"kind": inc.kind, "farm_id": inc.farm_id, "start": inc.start, "end": inc.end,
                        "detected": bool(hits), "rules": sorted({a["rule"] for a in hits}),
                        "severity": sorted({a["severity"] for a in hits}),
                        "delay_days": None if first is None else max(0, (first - inc.start).days)})
    other = [a for a in alerts if a["alert_id"] not in used and a["rule"] not in REMINDER_RULES]
    farms_with_incident = {i.farm_id for i in incidents}
    detected = sum(r["detected"] for r in results)
    return {"incidents": results, "detected": detected, "missed": len(results) - detected,
            "recall": ratio(detected, len(results)),
            "other_field_alerts": other,
            "control_farm_alerts": [a for a in other if a["farm_id"] not in farms_with_incident]}


def as_date(value):
    return value if isinstance(value, date) else date.fromisoformat(str(value)[:10])
