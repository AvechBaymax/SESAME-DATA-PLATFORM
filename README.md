# SESAME-DATA-PLATFORM

## Start the local services

1. Copy `.env.example` to `.env` and fill in `MINIO_ACCESS_KEY` and
   `MINIO_SECRET_KEY`: the credentials of the S3-compatible object storage
   (RustFS; the variable names are kept from the earlier MinIO setup). Use a
   secret of at least 8 characters. On Linux/WSL set `AIRFLOW_UID` to the
   number `id -u` prints, so Airflow can write its logs.
2. From the repository root, create the mounted folders once and start the
   stack. `--env-file .env` matters: Compose otherwise looks for `.env` next to
   the Compose file.

```bash
mkdir -p logs plugins
docker compose --env-file .env -f infrastructure/docker/docker-compose.yml up -d --build
```

The stack: RustFS (object storage), Postgres (Airflow metadata and the Iceberg
catalog), Kafka, a Spark master and worker, the sensor stream
(`spark-streaming`), Airflow and Grafana.

One Dockerfile (`infrastructure/docker/dockerfile`) builds two images that
share the same extra Spark jars in `/opt/spark/extra-jars`:

- `sesame-spark` (target `spark`): Spark master and worker.
- `sesame-airflow` (target `airflow`): Airflow plus the PySpark driver.

The jars are Apache Iceberg 1.12.0 (Spark 3.5 runtime), the PostgreSQL JDBC
driver, `hadoop-aws` 3.3.4 with the AWS SDK bundle (S3A) and the Spark Kafka
source for Structured Streaming, all matching Spark 3.5.4.

`infrastructure/spark/spark-defaults.conf` makes `lakehouse` the default
Spark catalog: an Iceberg **JDBC catalog** stored in the Postgres database
`iceberg_catalog`, with table files under `s3a://lakehouse/warehouse`. S3A
points at `http://rustfs:9000` and reads the credentials from
`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, which Compose fills from the
keys above. A table is addressed as `lakehouse.<layer>.<table>`, for example
`lakehouse.silver.fact_weather_daily`.

On start-up:

- Postgres creates the `iceberg_catalog` database on a fresh volume, and
  `airflow-init` creates it on an existing one (`python -m common.init_catalog`).
- `airflow-init` creates the buckets `landing-zone` (raw files) and
  `lakehouse` (Iceberg tables) (`python -m common.init_buckets`).
- `kafka-init` creates the topics `sesame.sensor.raw` and
  `sesame.sensor.raw.dlq`.

Check that Spark can create and update Iceberg tables on RustFS:

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark-jobs/smoke_iceberg.py
# -> Iceberg OK: 3 rows, 2 day partitions, 2 snapshots at s3a://lakehouse/warehouse/smoke/sensor_check
```

| Service | URL |
| --- | --- |
| Airflow | http://localhost:8080 (admin / admin) |
| Spark master | http://localhost:8081 |
| RustFS console | http://localhost:9001 |
| Kafka (from the host) | localhost:9092 |
| Sensor stream (Spark UI, Structured Streaming tab) | http://localhost:4040 |
| Serving database for the web app (Postgres) | localhost:5433, database `sesame` |
| Grafana (monitoring dashboards, see `docs/monitoring.md`) | http://localhost:3000 (admin / admin) |

The Postgres user and password (`airflow` / `airflow`) and the Airflow admin
login are local development defaults; production uses separate secrets.

## Mock data for the PoC

Until the growing season starts, sensor and farm data are simulated. Install
the project once from the repository root (copy `.env.example` to `.env`
first), then run the modules with `python -m`:

```bash
python3 -m pip install -r requirements.txt -e ".[dev]"

# Farm/plot/season/device config, planned field operations and reference data -> object storage (landing-zone)
python3 -m mock_iot.user_config_mock
python3 -m mock_iot.mock_fao_db

# Live sensor stream -> Kafka topic sesame.sensor.raw
python3 -m mock_iot.producer --mode live --interval 5

# A whole simulated season, written to a file instead of Kafka
python3 -m mock_iot.producer --mode backfill --planting-date 2025-11-15 \
    --start 2025-11-10 --days 85 --sink jsonl --output data/sensor_season.jsonl
```

The simulator runs a soil water balance (FAO-56 ET0 x Kc by days after
sowing, rain, sprinkler irrigation, drainage), so every reading is consistent
with the others and with the weather. Useful options:

- `--weather nasa` drives a backfill with NASA POWER daily data for the same
  point (falls back to a Binh Thuan climatology where NASA has no data).
- `--drainage poor` makes the plot pond after heavy rain (waterlogging
  scenario: VWC up, soil O2 down).
- `--fault-rate 0.02` injects malformed, out-of-range, missing-field,
  duplicate and late messages for DLQ and data-quality tests. The fault type
  is sent as the Kafka header `x-mock-fault`.
- `--devices N`, `--farm-id`, `--lat/--lon`, `--soil-texture` describe the
  plot; use the same values for `user_config_mock` so the data joins.

API ingesters (need `.env`; `OWM_API_KEY` for OpenWeatherMap) land raw JSON in
object storage, defaulting to the same farm and location as the mocks:

```bash
python3 -m mock_iot.nasa_ingest
python3 -m mock_iot.owm_ingest
python3 -m mock_iot.isric_ingest
```

IDs nest farm -> plot -> season/device: `BINHTHUAN_01` -> `BINHTHUAN_01_P01`
-> `BINHTHUAN_01_P01_2026DX` (DX = Dong Xuan, XH = Xuan He, KH = other) and
`SN_BINHTHUAN_01_P01_01`. The config's `farm`, `plot`, `season` and `devices`
sections map to the Silver dimensions; the plan file lands under
`field_operation/farm_id=.../season_id=.../` with one `planned` row per sowing,
fertilizer, weed-control and harvest operation.

Shared code lives in `src/common/`: `config` (`.env`, object storage/Kafka settings,
no default credentials), `minio_utils` (S3 client for RustFS, `build_key`,
`upload_raw_json`), `http_utils` (`get_json` with retry), plus sesame
parameters from FAO-56 and the Binh Thuan guide (`crop`), soil hydraulics
(`soil`), FAO-56 Penman-Monteith (`et0`) and the farm profile (`farm`).
Object storage credentials are required: copy `.env.example` to `.env` and fill them
in. Run the tests with `python3 -m pytest`. The Spark tests need Java (they
are skipped without it); the Iceberg MERGE test also needs
`ICEBERG_SPARK_JAR` set to an `iceberg-spark-runtime-3.5_2.12` jar, and the DAG
tests run only where Airflow is installed.

## Run the pipeline (PoC)

Spark jobs live in `src/jobs/`, shared Spark code in `src/lakehouse/`, and the
Airflow DAGs in `dags/`.

The PoC monitors four demo farms spread over Binh Thuan, listed once in
`DEMO_FARMS` (`src/common/farm.py`). Each sits in a different NASA POWER
weather cell (about 0.5° x 0.625°, so farms closer together would get the same
NASA weather) and differs in soil, drainage or sowing date. All are sown in
the Dong Xuan 2025-26 season:

| Farm | Area | Soil, drainage | Sown | Sensors | Scenario |
| --- | --- | --- | --- | --- | --- |
| `BINHTHUAN_01` (11.08, 108.12) | Ham Thuan Bac | loamy sand, good | 15/11/2025 | 2 | reference plot |
| `BINHTHUAN_02` (11.28, 108.50) | Bac Binh | loamy sand, **poor** | 25/11/2025 | 2 | ponds after heavy rain |
| `BINHTHUAN_03` (11.10, 107.68) | Tanh Linh | sandy loam, good | 20/12/2025 | 2 | sown late in the window |
| `BINHTHUAN_04` (10.72, 107.72) | Ham Tan | sand, good | 05/12/2025 | 1 | dries out fast |

The points are illustrative. Add a farm to `DEMO_FARMS` and both DAGs pick it up.

| DAG | Schedule | What it does |
| --- | --- | --- |
| `sesame_poc_bootstrap` | manual | Per farm (one task group each): uploads the farm/season config and field plan, fetches SoilGrids and the NASA POWER weather of the season (01/11/2025 to 15/03/2026). Uploads the reference data once, loads everything into Bronze, builds Silver, then Gold |
| `sesame_ingest_daily` | 23:00 UTC (06:00 VN) | Per farm: NASA POWER (window D-14 to D-7) into Bronze and Silver; OpenWeatherMap (skipped without `OWM_API_KEY`) into Bronze; then Gold again, with the sensor readings streamed in since |

The Spark tasks are one per source, not per farm: each loads every farm. A
Bronze task waits for all farms' ingest tasks and then loads whatever landed,
so one farm's failed API call does not hold up the others (that task stays
red until it is cleared and re-run).

Trigger the bootstrap from the Airflow UI, or run the same steps by hand
(shown for one farm; repeat with each farm's values from the table above):

```bash
python -m mock_iot.user_config_mock --farm-id BINHTHUAN_02 --lat 11.28 --lon 108.50 \
    --area 8000 --soil-texture loamy_sand --drainage poor --planting-date 2025-11-25 --devices 2
python -m mock_iot.mock_fao_db
python -m mock_iot.isric_ingest --farm-id BINHTHUAN_02 --lat 11.28 --lon 108.50
python -m mock_iot.nasa_ingest --farm-id BINHTHUAN_02 --lat 11.28 --lon 108.50 \
    --start 20251101 --end 20260315
docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark-jobs/landing_to_bronze.py --source all
docker exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/spark-jobs/bronze_to_silver.py --source all
```

`landing_to_bronze.py` loads only files it has not loaded before, so it can be
re-run safely. `bronze_to_silver.py` parses the Bronze payloads into the Silver
tables of `docs/data-model.md` (sections 7 and 8), keeps the newest landing
file's row per key, checks the data (section 10; a failed check stops the job
before writing) and MERGEs into `lakehouse.silver.<table>`, so it can be
re-run too. Look at the result:

```bash
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e "
  SHOW TABLES IN lakehouse.silver;
  SELECT farm_id, min(date), max(date), count(*) FROM lakehouse.silver.fact_weather_daily GROUP BY 1;" 2>/dev/null
```

When NASA POWER or SoilGrids cannot be reached, write payloads with the same
structure (marked `"mock": true`) for every demo farm instead:

```bash
python -m mock_iot.mock_api_responses nasa --all-farms --start 20251101 --end 20260315
python -m mock_iot.mock_api_responses soilgrids --all-farms
```

## Sensor stream (PoC)

The `spark-streaming` service runs `src/jobs/sensor_stream.py` from the moment
the stack starts: Kafka `sesame.sensor.raw` -> `lakehouse.bronze.sensor_raw`
-> `lakehouse.silver.fact_sensor_reading`, with rejected messages in
`lakehouse.silver.quarantine_sensor` and unreadable ones also on the topic
`sesame.sensor.raw.dlq` (see `docs/data-model.md`, sections 6, 8 and 10). It
takes one of the Spark worker's two cores; the Airflow jobs use the other.
Build the Silver dimensions first (the bootstrap DAG), so readings can be
checked against `dim_device`.

Feed it with the simulated sensors of every demo farm, either a whole season
at once or live readings:

```bash
# A whole Dong Xuan season (10/11/2025 to 10/03/2026, about 81,000 messages),
# 2 % of them with injected faults; --weather nasa drives it with NASA POWER
docker exec airflow-scheduler python -m mock_iot.producer --all-farms --mode backfill \
    --weather nasa --fault-rate 0.02
# The same season with field incidents, so the alerts have something to catch:
# BINHTHUAN_01 pump broken at flowering, a local storm on BINHTHUAN_02 (poor
# drainage), BINHTHUAN_04's sensor silent for 2 days (src/mock_iot/scenarios.py)
docker exec airflow-scheduler python -m mock_iot.producer --all-farms --mode backfill \
    --weather nasa --fault-rate 0.02 --scenario demo
# Live: one reading per device every 5 seconds, stamped now (Ctrl+C stops it)
docker exec -it airflow-scheduler python -m mock_iot.producer --all-farms --mode live --interval 5
```

(From the host venv the same commands work with `python -m ...`, using
`localhost:9092`.) The stream logs one line per micro-batch:

```bash
docker logs -f spark-streaming 2>&1 | grep sensor_silver
# [sensor_silver] batch 2: 49999 message(s), 49010 reading(s), 595 quarantined {...}, 407 to DLQ
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e "
  SELECT farm_id, count(*), min(ts), max(ts) FROM lakehouse.silver.fact_sensor_reading GROUP BY 1;
  SELECT mock_fault, dq_rule, count(*) FROM lakehouse.silver.quarantine_sensor GROUP BY 1, 2;" 2>/dev/null
```

Restarting the service resumes from its checkpoint (volume
`spark_checkpoints`); a replayed message is not written twice. To start the
stream over, for example after its settings or the message schema changed,
reset it (deletes the sensor tables, checkpoints and the messages in the
sensor topics; asks first), then send the readings again:

```bash
bash infrastructure/scripts/reset_sensor_stream.sh
```

## Gold: water balance per season (PoC)

`src/jobs/silver_to_gold.py` (task `gold_build`, last in both DAGs) turns
Silver into the monitoring tables (`docs/data-model.md`, section 9):

- `lakehouse.gold.feat_season_daily`: per season and day, the FAO-56 water
  balance: ET0 from NASA POWER, Kc and growth stage by days after sowing, the
  growing root zone's available water, rain (plot gauges, else NASA),
  irrigation from the sensors, depletion and the stress coefficient Ks, plus
  soil moisture, soil O₂, leaf wetness, degree days and daily stress flags.
- `lakehouse.gold.agg_season_summary`: per season: rain, irrigation, crop
  water need (ETc) and use (ETa), stress, waterlogging and heat days, rain in
  the harvest window.
- `lakehouse.gold.agg_region_daily`: per province and day: how many farms are
  active, water-stressed, waterlogged or heat-stressed, and their averages.
- `lakehouse.gold.alert_event`: alerts, one per rule broken on consecutive
  days: drought at flowering, water stress, waterlogging, heavy rain at
  flowering or after harvest, heat, missing sensor data, low battery, and
  fertiliser / weeding / harvest reminders, each with a Vietnamese message.

Each run recomputes the tables from Silver. Run it by hand after new sensor
data, or let the daily DAG do it:

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --conf spark.sql.shuffle.partitions=4 /opt/spark-jobs/silver_to_gold.py
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e "
  SELECT season_id, status, round(precip_total_mm) rain, round(irrigation_total_mm) irrigation,
         round(etc_total_mm) etc, round(eta_etc_ratio, 2) eta_etc, water_stress_days, waterlog_days
  FROM lakehouse.gold.agg_season_summary ORDER BY 1;
  SELECT farm_id, rule, severity, start_date, days, message
  FROM lakehouse.gold.alert_event WHERE rule <> 'operation_due' ORDER BY farm_id, start_date;" 2>/dev/null
```

## Serving layer for the web app (PoC)

The web app reads Postgres, never the lakehouse. On the stack's Postgres
service, database `sesame` (created by `airflow-init`, `python -m common.init_serving`):

| Schema | Owner (writes) | Reads | Holds |
| --- | --- | --- | --- |
| `serving` | `data_platform` | `web_app` | Tables for the dashboard, filled by the data platform |
| `app` | `web_app` | `data_platform` | The web app's own tables (users, farms entered on the web, acknowledgements) |

Connect from the web backend on the host with `localhost:5433`, database
`sesame`, user `web_app`, password `web_app_dev` (set `WEB_DB_PASSWORD` and
`SERVING_DB_PASSWORD` in `.env` for anything shared). The full DDL:

```bash
docker exec airflow-scheduler python -m common.init_serving --print-ddl
```

| Table | One row per | Filled |
| --- | --- | --- |
| `farm_status` | plot: latest season and its state (stage, depletion, `status_color`: normal / water_stress / waterlogged / alert) | after `gold_build` |
| `region_daily` | province and day | after `gold_build` |
| `season_info`, `season_daily`, `season_summary` | season; season and day (water balance, sensors, flags) | after `gold_build` |
| `weather_daily` | farm, day and source (`nasa_power`, `sensor`) | after `gold_build` |
| `field_operations`, `soil_layers` | operation; farm and soil layer | after `gold_build` |
| `alerts` | alert (`gold.alert_event`) | after `gold_build` |
| `data_quality_daily` | day and data-quality rule | after `gold_build` |
| `sensor_recent` | 15-minute reading, last 7 days of data | by the sensor stream, each micro-batch; re-synced from Silver by `serving_export` |
| `device_health` (view) | device: last reading, battery, signal, 24-hour coverage | live, from `sensor_recent` |

Task `serving_export` (`src/jobs/gold_to_serving.py`) runs after `gold_build` in
both DAGs. The demo season is in the past, so for a demo show it as if it were
still in the field:

```bash
docker exec -e SERVING_JDBC_URL=jdbc:postgresql://postgres:5432/sesame -e SERVING_DB_USER=data_platform \
    -e SERVING_DB_PASSWORD=data_platform_dev spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --conf spark.sql.shuffle.partitions=4 \
    /opt/spark-jobs/gold_to_serving.py --as-of 2026-01-10
```

## Evaluation and benchmarks

`docs/evaluation.md` describes how to measure the pipeline: data-quality
precision and recall on injected faults, completeness and exactly-once after
killing the stream, latency and throughput, batch durations, Gold invariants,
alert detection on the demo incidents and serving query times, with a
reference run. The checks are read-only:

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --conf spark.sql.shuffle.partitions=4 /opt/spark-jobs/evaluate_pipeline.py 2>/dev/null
docker exec airflow-scheduler python -m benchmarks.serving_bench --host postgres --port 5432
```

## Monitoring (Grafana)

Grafana (http://localhost:3000) is provisioned from `infrastructure/grafana/`:
three dashboards (pipeline health, data quality and devices, stream benchmark) and
six alert rules for the operators. It reads Postgres with the read-only login
`grafana_ro`: the serving tables, the Airflow DAG and task runs, and schema `ops`,
where the sensor stream writes one row per micro-batch (counts, rejects per rule,
latency) and its query progress (rates, Kafka backlog). Details, demo notes and
how to change a dashboard: `docs/monitoring.md`.

## Sesame farm monitoring dashboard

`web/` is the OpenSesame front end: plain HTML/CSS/JS (no build step) with
five pages routed in the browser:

| Path | Page |
| --- | --- |
| `/` | Region overview: program shortfalls, KPIs, production map, supply forecast, stage distribution, province weather, farm list |
| `/farm/<id>` | Farm detail: satellite map with blocks (colour by status, forecast, logs or quality), forecast, current weather, alerts, blocks |
| `/farm/<id>/block/<B01>` | Block detail: location, soil moisture, activity log |
| `/product` | Products and lineage (harvest batch → factory intake → processing → product) |
| `/qr/<sku>` | Traceability page with a QR code |

Data: the 13 region farms, their blocks and the products are **mock data**
(`web/data.js`, deterministic). The real farm (`CUCHI_02`, marked *Dữ liệu
thật*) comes from `/api/monitor`, and the province weather cards come live from
Open-Meteo. Basemaps are Esri (street map and World Imagery, no API key).

For the real farm, `/api/monitor` reads Google Earth Engine at the configured
point (Cu Chi, 11.00° N, 106.40° E by default). ERA5-Land supplies daily temperature, precipitation, and
dew-point estimates; Sentinel-2 supplies NDVI; SoilGrids supplies soil texture
and pH; SRTM supplies elevation. These are satellite/reanalysis estimates,
not live on-field sensor measurements.

**Local run:** install the root `requirements.txt`, authenticate Earth Engine
once in your user account, then start the dashboard:

```bash
python3 -m pip install -r requirements.txt
earthengine authenticate
cd web
python3 local_server.py
```

The API uses the project ID from the supplied script by default. Set
`GEE_PROJECT_ID` in `web/.env` to override it. The selected Google Cloud
project must have the Earth Engine API enabled and be registered for Earth
Engine.

**Crop rules.** `/api/monitor` also checks the current season against the
black sesame guide (`config/sesame_rules.json`, rules R01-R11: temperature,
season and heavy rain, waterlogging, dry spell at flowering, soil pH and
texture, sowing window, care schedule, NDVI, humidity) and the dashboard shows
the result under **Crop rules**. The weather rules use the ERA5-Land days since
sowing, so they report `NO_DATA` until ERA5-Land (a few days behind real time)
covers the season. Settings, in `web/.env` or the Vercel environment:

| Variable | Default | Meaning |
| --- | --- | --- |
| `SEASON_PLANTING_DATE` | `2026-11-15` | Sowing date of the season the rules check |
| `FARM_ID`, `FARM_LAT`, `FARM_LON` | `CUCHI_02`, `11.0`, `106.4` | Point queried in Earth Engine |
| `ALLOW_SIMULATION` | `1` | `0` turns off `/api/evaluate` |
| `FARM_AREA_M2` | `5000` | Field area; draws an approximate (dashed) outline on the map |
| `FARM_BOUNDARY_GEOJSON` | empty | Real field outline, a GeoJSON Polygon in lon/lat, e.g. `{"type":"Polygon","coordinates":[[[106.4,11.0],...]]}` |

**Field map.** *Your land* shows the field on a Leaflet map: Esri World
Imagery as the high-resolution base (no API key), plus a Sentinel-2 true-color
composite of the last 60 days and an NDVI overlay served as Earth Engine tiles
by `/api/monitor` (switch them in the map's layer control). **Google Maps ↗**
opens the same point in Google Maps satellite view.

The rule code lives in `api/_rules.py` (files starting with `_` are helpers,
not Vercel functions). `POST /api/evaluate` runs the rules on a test scenario
from `config/scenarios.json` (optionally with overrides) or on a posted
context, without Earth Engine. With the local server running:

```bash
python3 scripts/push_test_data.py --all                       # every scenario vs. its "expected"
python3 scripts/push_test_data.py --scenario cold_snap --set weather.temp_c=15
curl -X POST localhost:8765/api/evaluate -d '{"scenario": "waterlogging"}'
```

**Vercel deployment:** import this repository and keep **Root Directory** at
the repository root. `vercel.json` serves the dashboard from `web/` and the
Earth Engine API from `api/`. Add `GEE_PROJECT_ID` and
`GEE_SERVICE_ACCOUNT_JSON` as server-side environment variables in Vercel.
The latter must contain a service-account
JSON key whose account has access to the registered Earth Engine project.
Keep the key private and never commit it. Redeploy after setting the
environment variables. The credential stays in the Python API and is never
sent to the browser. The API caches successful responses for 30 minutes.

**Data dashboard (`/dashboard`):** a separate page that reads the `serving`
schema copied to Supabase (farm status, water balance, sensors, alerts). Set
`SUPABASE_URL` and `SUPABASE_ANON_KEY` (the anon key, never `service_role`) in
Vercel; `api/config.py` passes them to the page. Setup, data flow and the alert
rules are in [docs/dashboard.md](docs/dashboard.md).
