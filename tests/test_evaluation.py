"""Scoring rules of the pipeline evaluation (benchmarks.evaluation)."""
from datetime import date

from benchmarks import evaluation as ev
from mock_iot.scenarios import Incident


def test_dq_report_counts_expected_outcomes_and_detection():
    rows = [
        (None, "accepted", None, 950),
        (None, "quarantined", "device_id in dim_device", 2),     # false positive
        ("malformed", "quarantined", "valid_json", 10),
        ("missing_field", "quarantined", "required_fields", 9),
        ("missing_field", "accepted", None, 1),                   # missed
        ("out_of_range", "quarantined", "rh_pct 0-100", 8),
        ("out_of_range", "quarantined", "valid_json", 1),         # caught, but by the wrong rule
        ("duplicate", "deduplicated", None, 7),
        ("late", "accepted", None, 1),
        ("late", "deduplicated", None, 6),
    ]
    r = ev.dq_report(rows)
    assert r["by_fault"]["clean"]["as_expected"] == 950
    assert r["by_fault"]["out_of_range"]["as_expected"] == 8
    assert r["by_fault"]["late"]["as_expected_pct"] == 100.0
    assert r["by_fault"]["duplicate"]["deduplicated"] == 7
    d = r["detection"]
    assert (d["tp"], d["fn"], d["fp"]) == (28, 1, 2)
    assert d["tn"] == 950 + 7 + 7
    assert d["recall"] == round(28 / 29, 4)
    assert d["precision"] == round(28 / 30, 4)


def test_dq_report_lost_clean_messages_are_not_scored_as_negatives():
    r = ev.dq_report([(None, "lost", None, 5), ("malformed", "lost", None, 2)])
    assert r["detection"]["tn"] == 0 and r["detection"]["fn"] == 2
    assert r["detection"]["precision"] is None


def test_completeness_report_flags_gaps_duplicates_and_lag():
    ok = ev.completeness_report([(0, 100, 100, 99, 100)], {"accepted": 98, "quarantined": 2}, 98, 98)
    assert ok["ok"] and ok["behind_kafka"] == 0
    bad = ev.completeness_report([(0, 101, 99, 99, 105)], {"accepted": 95, "lost": 1}, 95, 94)
    assert not bad["ok"]
    assert (bad["bronze_duplicates"], bad["offset_gaps"], bad["behind_kafka"]) == (2, 1, 5)
    assert bad["silver_duplicate_keys"] == 1


def test_percentile_and_summary():
    values = list(range(1, 101))
    assert ev.percentile(values, 50) == 50
    assert ev.percentile(values, 95) == 95
    assert ev.percentile([], 50) is None
    assert ev.summarize([2.0, 4.0])["mean"] == 3.0


def test_parse_stream_log_reads_the_batch_lines():
    lines = [
        "26/12/01 WARN something else",
        "[sensor_silver] batch 2: 49999 message(s), 49010 reading(s), 595 quarantined {'valid_json': 200}, "
        "407 to DLQ, serving updated, 21.0 s",
        "[sensor_silver] batch 3: 0 message(s), 0 reading(s), 0 quarantined {}, 0 to DLQ, serving updated, 0.4 s",
    ]
    batches = ev.parse_stream_log(lines)
    assert [b["messages"] for b in batches] == [49999, 0]
    report = ev.stream_log_report(batches, min_messages=1)
    assert report["batches"] == 1 and report["messages_per_second"] == round(49999 / 21.0, 1)


def test_match_alerts_finds_incidents_delay_and_control_farm_alerts():
    incidents = [Incident("pump_failure", "F1", date(2026, 1, 1), date(2026, 1, 15)),
                 Incident("storm", "F2", date(2026, 1, 5), date(2026, 1, 6)),
                 Incident("sensor_outage", "F4", date(2026, 1, 3), date(2026, 1, 4), device_id="D4")]
    alerts = [
        {"alert_id": "a", "farm_id": "F1", "device_id": None, "rule": "drought_flowering", "severity": "critical",
         "start_date": date(2026, 1, 6), "end_date": date(2026, 1, 16)},
        {"alert_id": "b", "farm_id": "F2", "device_id": None, "rule": "waterlogging", "severity": "critical",
         "start_date": date(2026, 1, 6), "end_date": date(2026, 1, 7)},
        {"alert_id": "c", "farm_id": "F3", "device_id": None, "rule": "heat_stress", "severity": "warning",
         "start_date": date(2026, 1, 2), "end_date": date(2026, 1, 2)},
        {"alert_id": "d", "farm_id": "F3", "device_id": None, "rule": "operation_due", "severity": "info",
         "start_date": date(2026, 1, 2), "end_date": date(2026, 1, 2)},
    ]
    r = ev.match_alerts(incidents, alerts)
    by_kind = {i["kind"]: i for i in r["incidents"]}
    assert by_kind["pump_failure"]["detected"] and by_kind["pump_failure"]["delay_days"] == 5
    assert by_kind["storm"]["delay_days"] == 1
    assert not by_kind["sensor_outage"]["detected"]
    assert r["recall"] == round(2 / 3, 4)
    assert [a["alert_id"] for a in r["control_farm_alerts"]] == ["c"]   # reminders are not counted
