"""Every 15 minutes: copy serving.sensor_recent to the Supabase replica of the data dashboard.

The daily DAG copies every serving table once a day, after serving_export. Sensor
readings arrive all day through the stream, and the dashboard's live alerts (device
offline after 60 minutes, low battery, low soil oxygen) need them within minutes,
so sensor_recent alone is copied again on this schedule. The task is skipped when
SUPABASE_DB_HOST is not set. One run at a time; a run that cannot finish in 10
minutes is stopped rather than piling up behind the next one.
"""
from datetime import datetime, timedelta

from airflow import DAG

from sesame_tasks import supabase_sync

with DAG(
    dag_id="sesame_supabase_sync",
    description="serving.sensor_recent -> Supabase replica (data dashboard), every 15 minutes",
    start_date=datetime(2026, 12, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=10),
    tags=["sesame", "serving", "supabase"],
) as dag:
    supabase_sync(tables=("sensor_recent",), task_id="sync_sensor_recent")
