"""sensor_recent: the 7-day window, the Silver comparison and the stream's failure handling
(skipped without PySpark or Java)."""
import shutil
from datetime import datetime, timedelta

import pytest

pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java is required for Spark", allow_module_level=True)

from lakehouse import serving, serving_jdbc

JDBC = {"url": "jdbc:postgresql://nowhere/sesame", "user": "u", "password": "p", "driver": "org.postgresql.Driver"}
LAST = datetime(2026, 3, 10)


def readings(spark, rows):
    return spark.createDataFrame(rows, "device_id STRING, ts TIMESTAMP")


def every_15_min(device, start, end):
    t, out = start, []
    while t <= end:
        out.append((device, t))
        t += timedelta(minutes=15)
    return out


def test_recent_window_keeps_the_last_seven_days(spark):
    df = readings(spark, every_15_min("D1", LAST - timedelta(days=10), LAST))
    window, last = serving_jdbc.recent_window(df)
    assert last == LAST
    assert window.agg({"ts": "min"}).first()[0] == serving.recent_cutoff(LAST)
    assert window.count() == 7 * 96 + 1                  # both ends included, like the prune


def test_recent_window_of_no_readings(spark):
    window, last = serving_jdbc.recent_window(readings(spark, []))
    assert last is None and window.count() == 0


def test_compare_recent_finds_missing_devices_and_ignores_pruned_rows(spark, monkeypatch):
    silver = readings(spark, every_15_min("D1", LAST - timedelta(days=10), LAST)
                      + every_15_min("D2", LAST - timedelta(days=2), LAST))
    # serving: D1's last 7 days only (older rows are pruned on purpose), D2 missing, a newer live D3 row
    served = readings(spark, every_15_min("D1", serving.recent_cutoff(LAST), LAST)
                      + [("D3", LAST + timedelta(hours=1))])
    monkeypatch.setattr(serving_jdbc, "read", lambda *_: served)
    report = serving_jdbc.compare_recent(spark, JDBC, silver)
    # D3's newer row moves the window start an hour later: 4 of D1's rows fall out of it
    assert report["gaps"] == {"D2": 2 * 96 + 1}
    assert report["serving_rows"] == 7 * 96 + 1 - 4


def test_compare_recent_ok_when_serving_is_complete(spark, monkeypatch):
    silver = readings(spark, every_15_min("D1", LAST - timedelta(days=3), LAST))
    monkeypatch.setattr(serving_jdbc, "read", lambda *_: silver)
    assert serving_jdbc.compare_recent(spark, JDBC, silver)["gaps"] == {}


def test_stream_counts_failed_serving_writes_and_resets(monkeypatch, capsys):
    from jobs import sensor_stream

    monkeypatch.setitem(sensor_stream.SERVING_FAILURES, "in_a_row", 0)

    def down(*_args, **_kw):
        raise RuntimeError("connection refused")

    monkeypatch.setattr(serving_jdbc, "upsert_recent", down)
    assert sensor_stream.write_recent(None, None, JDBC) == "serving failed"
    assert sensor_stream.write_recent(None, None, JDBC) == "serving failed"
    out = capsys.readouterr().out
    assert "ERROR serving.sensor_recent not updated (2 batch(es) in a row" in out
    monkeypatch.setattr(serving_jdbc, "upsert_recent", lambda *_a, **_k: None)
    assert sensor_stream.write_recent(None, None, JDBC) == "serving updated"
    assert sensor_stream.SERVING_FAILURES["in_a_row"] == 0
    assert "writable again after 2 failed batch(es)" in capsys.readouterr().out
    assert sensor_stream.write_recent(None, None, None) == "serving off"
