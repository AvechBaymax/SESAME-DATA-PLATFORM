# Evaluating the pipeline

How to measure that the platform does what it claims: bad sensor data is caught,
nothing is lost or written twice (also after a crash), how fresh the data is,
how fast it runs, whether the FAO-56 results are sound, whether the alerts find
the field problems, and how fast the serving database answers.

Everything below runs on the Docker Compose stack. The checks only **read**
the data, except B2 (it kills the stream on purpose) and B3 (it changes the
stream's micro-batch interval).

| # | What | Metric | Tool | Pass when |
|---|---|---|---|---|
| B1 | Data quality of the sensor stream | precision, recall, F1, false-positive rate per injected fault | `evaluate_pipeline.py dq` | recall = 1, FP = 0 |
| B2 | Completeness, exactly-once, crash recovery | offset gaps, duplicates, lost messages, after a `docker kill` | `evaluate_pipeline.py completeness` | all 0 |
| B3 | Freshness (latency) | Kafka → Bronze and Kafka → Silver delay: p50 / p95 / p99 | `evaluate_pipeline.py latency` | within 2 trigger intervals |
| B4 | Throughput | messages/s of the Silver micro-batches; end to end msg/s | `benchmarks.stream_log`, `evaluate_pipeline.py latency` | — (report) |
| B5 | Batch jobs | duration of each Airflow task / DAG run | Airflow metadata DB | — (report) |
| B6 | Gold correctness | FAO-56 reference examples; water-balance invariants | `pytest`, `evaluate_pipeline.py gold` | tests pass, 0 violations |
| B7 | Alerts | incidents detected, detection delay, alerts on the control farm | `evaluate_pipeline.py alerts` | 3/3 detected, 0 on control |
| B8 | Serving | query time p50 / p95, export idempotency, web_app read-only; sensor_recent vs Silver | `benchmarks.serving_bench`, `evaluate_pipeline.py serving` | identical re-export, read-only, 0 missing |
| B9 | Resources | CPU and memory per container | `docker stats` | — (report) |

Code: `src/jobs/evaluate_pipeline.py` (Spark, reads the lakehouse),
`src/benchmarks/` (scoring rules, serving benchmark, log parser; unit tests in
`tests/test_evaluation.py`).

## Before you start

```bash
docker compose --env-file .env -f infrastructure/docker/docker-compose.yml up -d
mkdir -p results
# shorthand used below
EVAL="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.sql.shuffle.partitions=4 /opt/spark-jobs/evaluate_pipeline.py"
```

The bootstrap DAG must have run (Silver dimensions, NASA weather). For a clean
measurement start the stream from nothing, so earlier test messages do not mix
in (this deletes the sensor tables and topics):

```bash
printf 'reset\n' | bash infrastructure/scripts/reset_sensor_stream.sh
```

Each check prints a table and a last line `EVAL_JSON {...}` with every number.
`--since` / `--until` (UTC, Kafka timestamp) limit `dq` and `latency` to one run.

## B1 + B2 + B4: one season with faults, killed in the middle

```bash
date -u +"%Y-%m-%d %H:%M:%S" > results/run1_start.txt
docker stats --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' > results/stats_run1.txt &   # B9, stop with kill %1
docker exec airflow-scheduler python -m mock_iot.producer --all-farms --mode backfill \
    --weather nasa --fault-rate 0.05 --scenario demo
# while the stream works through it (watch: docker logs -f spark-streaming | grep sensor_silver)
docker kill spark-streaming; sleep 10; docker start spark-streaming
# wait until the log shows the last batch, then
$EVAL dq completeness latency --since "$(cat results/run1_start.txt)" 2>/dev/null | tee results/run1.txt
docker logs spark-streaming 2>&1 | docker exec -i airflow-scheduler \
    python -m benchmarks.stream_log --min-messages 1000 | tee results/run1_throughput.txt
```

How the faults are scored (`src/benchmarks/evaluation.py`): every Bronze
message is followed to where it ended up — `accepted` (its offset is in
`silver.fact_sensor_reading`), `quarantined`, `deduplicated` (an earlier message
already holds its device and time) or `lost`. `malformed`, `missing_field` and
`out_of_range` must be quarantined by the right rule; `duplicate` must be
deduplicated; `late` may be accepted or deduplicated; clean readings must be
accepted. Completeness checks that Bronze holds every Kafka offset exactly once
and that no message is `lost`. A `lost` count right after a run usually means
the last micro-batch has not run yet: wait and run the check again.

## B3: latency at two micro-batch intervals

```bash
# default interval (1 minute): live readings for 5 minutes (stop with Ctrl+C)
date -u +"%Y-%m-%d %H:%M:%S" > results/run2_start.txt
docker exec -it airflow-scheduler python -m mock_iot.producer --all-farms --mode live --interval 5
date -u +"%Y-%m-%d %H:%M:%S" > results/run2_end.txt
$EVAL latency --since "$(cat results/run2_start.txt)" --until "$(cat results/run2_end.txt)" 2>/dev/null | tee results/run2.txt

# 10-second interval: set it, recreate the stream, repeat, then set it back
SENSOR_TRIGGER="10 seconds" docker compose --env-file .env -f infrastructure/docker/docker-compose.yml \
    up -d --no-deps --force-recreate spark-streaming
# ... same three commands with run3_* ...
docker compose --env-file .env -f infrastructure/docker/docker-compose.yml up -d --no-deps --force-recreate spark-streaming
```

Latency = table write time − Kafka timestamp of the message. Bronze is written
on the next trigger, Silver on the trigger after that, so the expected delay is
up to one interval (Bronze) and up to two (Silver).

## B5: batch job durations

Run the bootstrap DAG (and the daily DAG) from the Airflow UI, then:

```bash
docker exec airflow-postgres psql -U airflow -d airflow -c "
  SELECT task_id, state, round(duration::numeric, 1) AS seconds
  FROM task_instance
  WHERE dag_id = 'sesame_poc_bootstrap'
    AND run_id = (SELECT run_id FROM dag_run WHERE dag_id = 'sesame_poc_bootstrap'
                  ORDER BY start_date DESC LIMIT 1)
  ORDER BY start_date;" | tee results/batch_tasks.txt
docker exec airflow-postgres psql -U airflow -d airflow -c "
  SELECT dag_id, run_id, state, end_date - start_date AS duration
  FROM dag_run ORDER BY start_date DESC LIMIT 10;"
```

## B6 + B7: Gold and alerts

After the stream has caught up, recompute Gold (task `gold_build`, or
`spark-submit /opt/spark-jobs/silver_to_gold.py`), then:

```bash
pytest tests/test_common.py tests/test_gold.py -q        # FAO-56 Examples 8 and 18, water balance
$EVAL gold alerts 2>/dev/null | tee results/gold_alerts.txt
```

`gold` counts the rows breaking each invariant (one row per season and day, no
missing day, 0 ≤ depletion ≤ TAW, RAW ≤ TAW, 0 ≤ Ks ≤ 1, ETa ≤ ETc, Kc and ET0
in range, season totals = sum of the days). `alerts` matches `gold.alert_event`
with the incidents of `src/mock_iot/scenarios.py`: an incident counts as
detected when an alert of its rules starts on that farm before the incident
ends + 7 days; the delay is counted from the incident's first day.
Use `--weather nasa` for the producer so the sensors and Gold see the same weather.

## B8: serving database

`sensor_recent` must hold every Silver reading of its 7-day window (the stream
writes it, `serving_export` re-syncs it from Silver):

```bash
$EVAL serving 2>/dev/null | tee results/serving_recent.txt   # missing readings per device: none
```

Query time, idempotency and the read-only login:

```bash
docker exec airflow-scheduler python -m benchmarks.serving_bench --host postgres --port 5432 \
    | tee results/serving.txt
# export idempotency: fingerprint, export again, compare
docker exec airflow-scheduler python -m benchmarks.serving_bench --host postgres --port 5432 \
    --checksum --save /tmp/serving_before.json
#   (re-run the serving_export task in Airflow)
docker exec airflow-scheduler python -m benchmarks.serving_bench --host postgres --port 5432 \
    --checksum --compare /tmp/serving_before.json
```

## Reference run

Laptop-class machine, 4 cores, 15 GB RAM; stream on 1 core / 768 MB (the
default compose settings); one season of the 4 demo farms (81,287 messages,
5 % faults, demo incidents). Simulated sensors driven by climatology because
the test machine could not reach NASA POWER.

| Check | Result |
|---|---|
| B1 | 2,388 invalid messages: precision 1.0, recall 1.0, 0 false positives on 78,899 valid ones |
| B2 | stream killed (SIGKILL) mid-run: 0 offset gaps, 0 duplicates, 0 lost, 0 duplicate Silver keys |
| B3 | trigger 1 min: Silver p50 89 s, p95 118 s · trigger 10 s: Silver p50 16 s, p95 19 s |
| B4 | 1,895 msg/s in the Silver micro-batches (81,287 messages, 42.9 s of processing) |
| B5 | landing→Bronze 19 s, Bronze→Silver 44 s, Silver→Gold 46 s, export 31 s (spark-submit, all sources) |
| B6 | FAO-56 tests pass; 0 invariant violations |
| B7 | 3/3 incidents detected (pump failure after 9–10 days, storm and outage the same day); 0 field alerts on the control farm |
| B8 | dashboard queries p95 ≤ 2.3 ms; re-export identical; web_app cannot write |
