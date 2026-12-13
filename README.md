# AtmoSync

Cold-chain container telemetry pipeline for validating, storing, and verifying refrigerated shipping sensor data (`temperature_c`, `humidity_pct`, `vibration_g`) in PostgreSQL.

## Problem Statement and Project Objective

Monitoring environmental conditions during agricultural cold-chain transportation is critical because gradual cooling drift, humidity swings, or excessive transit vibration can degrade perishable produce before arrival. AtmoSync addresses this by providing an end-to-end data engineering pipeline that ingests, validates, streams, transforms, and visualizes container telemetry (`temperature_c`, `humidity_pct`, `vibration_g`) across shipping routes.

The pipeline combines idempotent batch CSV loading and real-time Apache Kafka streaming into PostgreSQL, dbt Core analytics models for statistical baseline drift detection (`|z-score| >= 2.0`), and an Apache Superset dashboard for interactive container health monitoring.

## Prerequisites

- **Operating System:** Windows 10 / 11
- **Python:** Python 3.12 (separate `.venv` for ingestion/Kafka and `.venv-dbt` for dbt Core)
- **Version Control:** Git
- **Container Runtime:** Docker Desktop with WSL2 backend
- **Database Client (optional):** DBeaver Community
- **Running Core Services:** Existing PostgreSQL 16 (`atmosync-postgres` on `127.0.0.1:5432`) and Apache Kafka (`data_engineering/docker-compose.yml`, KRaft mode on `127.0.0.1:9092`)
- **BI Platform:** Apache Superset (`dashboard_visualization/docker-compose.superset.yml` on `127.0.0.1:8088`)

## Project Structure

- `generate_data.py` — Synthetic telemetry generator for 5 refrigerated containers (`C001`–`C005`).
- `sensor_readings.csv` — Baseline 240-row hourly telemetry dataset (`48` hours × `5` containers).
- `requirements.txt`, `requirements-dbt.txt` — Python dependencies for `.venv` and isolated `.venv-dbt`.
- `data_engineering/` — Data ingestion, PostgreSQL schema, Kafka streaming, and Python test suite:
  - `data_engineering/sql/001_add_constraints_and_indexes.sql` — Non-destructive migration adding `UNIQUE (container_id, timestamp_utc)` and a composite time-series index to `public.sensor_readings`.
  - `data_engineering/atmosync/config.py`, `db.py` — Environment configuration loader (`.env` / `PG*` / `DATABASE_URL`) and PostgreSQL connection helper.
  - `data_engineering/atmosync/ingest.py`, `validate.py` — Strict CSV schema/type validator, idempotent `ON CONFLICT DO NOTHING` loader, and post-ingestion checks.
  - `data_engineering/atmosync/kafka_config.py`, `kafka_topics.py`, `producer.py`, `consumer.py` — Kafka configuration, topic provisioning, independent producer, and DLQ-enabled consumer committing offsets only after DB success.
  - `data_engineering/docker-compose.yml` — Standalone Apache Kafka `3.9.0` (KRaft mode, no ZooKeeper) container definition.
  - `data_engineering/tests/test_ingestion.py`, `test_kafka_pipeline.py` — `pytest` suites covering Phase 1 and Phase 2.
- `dbt_transformations/` — dbt Core transformation project (`staging`, `intermediate`, `marts`), env-var-driven `profiles.yml`, `run_dbt.py` `.env` loader, macros, and data quality tests.
- `dashboard_visualization/` — Single-container Apache Superset `4.1.1` deployment (`Dockerfile.superset`, `docker-compose.superset.yml`, `superset_config.py`, `setup_superset.py`, `create_dashboard.py`).
- `screenshots/` — Project architecture, Apache Superset dashboard/chart captures, PostgreSQL, dbt, and Kafka verification screenshots.

## Project Screenshots & Demonstration

### 1. System Architecture
![AtmoSync Architecture](screenshots/01_architecture.png)
*End-to-end telemetry architecture connecting Python ingestion and Apache Kafka (KRaft) streaming to PostgreSQL 16, dbt Core transformations, and Apache Superset.*

### 2. Apache Superset Dashboard & Telemetry Visualizations
![Apache Superset Dashboard Overview](screenshots/02_superset_dashboard.png)
*`AtmoSync – Smart Container Monitoring Dashboard` showing native dashboard filters (`Container ID`, `Product`, `Route`, `Time Range`), methodology disclaimer, and KPI cards (`240` readings, `5` active containers, `3` containers with statistical drift anomalies, `5.62 °C` average temperature).*

![Temperature Trend Chart](screenshots/03_temperature_trend.png)
*Hourly temperature trend (`°C`) across `C001`–`C005` showing `C002` (`tomato`, `Nashik-Delhi`) drifting upward to `10.22 °C`.*

![Humidity Trend Chart](screenshots/09_humidity_trend.png)
*Hourly relative humidity (`%`) comparison across all five refrigerated shipping containers.*

![Container-wise Temperature Comparison](screenshots/10_container_temperature_comparison.png)
*Average temperature (`°C`) per container, highlighting elevated mean temperature on `C002` (`7.64 °C`).*

![Vibration Analysis by Container](screenshots/11_vibration_analysis.png)
*Average and maximum vibration (`g`) across `C001`–`C005`.*

### 3. Statistical Anomaly Analysis & Container Health Summary
![Statistical Anomaly Comparison](screenshots/04_statistical_anomaly_analysis.png)
*Counts of readings exceeding `|z-score| >= 2.0` relative to each container's initial 12-reading baseline (`C002`: `19`, `C001`: `7`, `C004`: `3`). Statistical drift indicators only — not confirmed biological spoilage.*

![Container Health Summary Overview](screenshots/05a_container_health_summary_overview.png)
*`marts.mart_container_health_summary` table view showing container metadata (`product`, `route`), `total_readings` (`48` each), and latest telemetry.*

![Container Health Summary Drift & Anomalies](screenshots/05_container_health_summary.png)
*`marts.mart_container_health_summary` drift columns showing `baseline_avg_temp_c`, `latest_temp_drift_c`, `latest_humidity_drift_pct`, `latest_temp_zscore`, and `statistical_drift_anomaly_count`.*

### 4. PostgreSQL, dbt Core & Apache Kafka Verification
![PostgreSQL sensor_readings Table](screenshots/06_postgresql_sensor_readings.png)
*PostgreSQL 16 `public.sensor_readings` table schema, `UNIQUE(container_id, timestamp_utc)` constraint, `240` total rows across `5` containers, and sample telemetry records.*

![dbt Models and Tests](screenshots/07_dbt_models_and_tests.png)
*dbt Core 1.11 model inventory (`staging`, `intermediate`, `marts`), `58/58` passing data quality tests, and `marts.mart_container_health_summary` query output.*

![Kafka Pipeline and Topics](screenshots/08_kafka_pipeline_topics.png)
*Apache Kafka 3.9.0 (KRaft) topic partitions (`sensor.readings` 5 partitions, `sensor.readings.dlq` 1 partition), consumer group offsets, and `data_engineering.atmosync.validate` output.*

## Setup (Python 3.12)

1. Create and activate the Python 3.12 virtual environment:

   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

2. Configure database credentials locally (never commit `.env`):

   ```powershell
   Copy-Item .env.example .env
   ```

   Edit `.env` with your local `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD` (or `DATABASE_URL`) for the existing `atmosync-postgres` instance (`127.0.0.1:5432`, `atmosync_db`, `atmosync_user`).

3. Apply the non-destructive schema constraints and time-series index (if not already applied):

   ```powershell
   Get-Content data_engineering\sql\001_add_constraints_and_indexes.sql -Raw | docker exec -i atmosync-postgres psql -v ON_ERROR_STOP=1 -U atmosync_user -d atmosync_db
   ```

## Usage

### Ingest CSV Data

Validates all 7 columns (`timestamp_utc`, `container_id`, `product`, `route`, `temperature_c`, `humidity_pct`, `vibration_g`), normalizes timestamps to UTC, rejects invalid rows, and inserts into `public.sensor_readings` with `ON CONFLICT (container_id, timestamp_utc) DO NOTHING`:

```powershell
.\.venv\Scripts\python.exe -m data_engineering.atmosync.ingest --csv sensor_readings.csv
```

### Validate Database Contents

Runs post-ingestion checks (total rows, per-container counts, UTC timestamp bounds, NULL counts, duplicate key checks, and numeric ranges):

```powershell
.\.venv\Scripts\python.exe -m data_engineering.atmosync.validate
```

### Run Tests

```powershell
.\.venv\Scripts\python.exe -m pytest -v data_engineering/tests
```

## Phase 2: Apache Kafka (KRaft) Streaming Pipeline

Architecture: `Python Sensor Producer → Apache Kafka (KRaft) → Python Consumer → PostgreSQL`

1. Start Apache Kafka `3.9.0` (KRaft mode; leaves the existing `atmosync-postgres` container and `atmosync_pgdata` volume untouched):

   ```powershell
   docker compose --env-file .env -f data_engineering/docker-compose.yml up -d --wait
   ```

2. Create the Kafka topics (`sensor.readings` with 5 partitions, `sensor.readings.dlq` with 1 partition):

   ```powershell
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.kafka_topics
   ```

3. Run the Kafka consumer (reads from `sensor.readings`, routes invalid payloads to `sensor.readings.dlq`, persists valid records idempotently into PostgreSQL, and commits offsets only after DB transaction success):

   ```powershell
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.consumer
   ```

4. In a separate terminal, run the Kafka producer (replay `sensor_readings.csv` safely without creating DB duplicates, or stream live readings):

   ```powershell
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.producer --mode csv --csv sensor_readings.csv
   # Or stream live synthetic batches:
   .\.venv\Scripts\python.exe -m data_engineering.atmosync.producer --mode live --ticks 3 --interval 1.0
   ```

## Phase 3: dbt Core Transformations (`staging` → `intermediate` → `marts`)

Lineage: `public.sensor_readings` (preserved read-only) → `staging` (views) → `intermediate` (views) → `marts` (tables) → Apache Superset.

### 1. Isolated dbt Virtual Environment (`.venv-dbt`)

Keep `.venv` dedicated to ingestion/Kafka and install dbt Core into `.venv-dbt`:

```powershell
py -3.12 -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
```

### 2. Safe `.env` Loading & `profiles.yml`

`dbt_transformations/profiles.yml` uses `env_var()` (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`) with no hardcoded credentials. Because dbt Core does not automatically read `.env`, use the wrapper script `dbt_transformations/run_dbt.py` (which loads `.env` into the child process environment without printing secrets):

```powershell
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py debug
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py parse
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py run
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py test
```

### 3. Models & Statistical Logic

- `staging.stg_sensor_readings` (view): standardized 1:1 view over `public.sensor_readings` with UTC date/hour buckets and split `origin_city` / `destination_city`.
- `intermediate.int_container_telemetry_enriched` (view): per-container sequence numbers, 1-hour deltas (`temp_delta_1h`, `humidity_delta_1h`, `vibration_delta_1h`), and trailing 6-reading moving averages (assuming hourly cadence).
- `intermediate.int_container_baseline_drift` (view): compares readings against each container's initial baseline window (default first `12` readings via `baseline_window_readings`). Uses `NULLIF(stddev, 0)` to guard against zero-variance division and flags `|z-score| >= 2.0` (`drift_zscore_cutoff`) as **`is_statistical_drift_anomaly`** — explicitly a **statistical anomaly heuristic, NOT confirmed spoilage**.
- `marts.dim_containers` (table): one row per container (`C001`–`C005`).
- `marts.fct_sensor_readings` (table): fact table at grain `(container_id, timestamp_utc)`.
- `marts.mart_container_health_summary` (table): per-container KPIs, latest values, baseline drift, peak `|z-score|`, and anomaly counts.

Override defaults via dbt `--vars`, for example:

```powershell
.\.venv-dbt\Scripts\python.exe dbt_transformations\run_dbt.py run --vars '{"baseline_window_readings": 12, "drift_zscore_cutoff": 2.0}'
```

### 4. Data Quality & Monitoring Tests

- Schema tests: `unique`, `not_null`, composite `unique_combination` on `(container_id, timestamp_utc)`, `accepted_values` on `product` (configurable via `accepted_products`), and `relationships` from `fct_sensor_readings` and `mart_container_health_summary` to `dim_containers`.
- Singular tests: `assert_no_future_timestamps` (error) and `assert_hourly_reading_continuity_per_container` (`severity: warn` monitoring check).

### 5. Apache Superset Connection

Connect Apache Superset to PostgreSQL using:
- **SQLAlchemy URI host/port:** `127.0.0.1:5432` (or `host.docker.internal:5432` if Superset runs inside Docker)
- **Database:** `atmosync_db`
- **Target Schema:** `marts` (`dim_containers`, `fct_sensor_readings`, `mart_container_health_summary`)

## Phase 4: Apache Superset Dashboard Platform

Single-container Apache Superset `4.1.1` deployment (1 Gunicorn worker, 4 threads, `1280m` memory limit, no Celery/Redis), bound strictly to `127.0.0.1:8088` with persistent metadata stored in named volume `atmosync_superset_home`.

1. Ensure `.env` contains `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_USERNAME`, `SUPERSET_ADMIN_FIRSTNAME`, `SUPERSET_ADMIN_LASTNAME`, `SUPERSET_ADMIN_EMAIL`, and `SUPERSET_ADMIN_PASSWORD` (see [.env.example](.env.example); never commit `.env`).

2. Build and start Superset independently of Kafka and PostgreSQL:

   ```powershell
   docker compose --env-file .env -f dashboard_visualization/docker-compose.superset.yml up -d --build --wait
   ```

3. Initialize metadata, create the admin user, verify `/health`, test PostgreSQL connectivity via `host.docker.internal:5432`, and register the `marts` datasets (`dim_containers`, `fct_sensor_readings`, `mart_container_health_summary`):

   ```powershell
   .\.venv\Scripts\python.exe dashboard_visualization\setup_superset.py --pg-host host.docker.internal
   ```

4. Access Superset locally at `http://127.0.0.1:8088` using the admin credentials in `.env`. To verify metadata persistence after a restart:

   ```powershell
   docker compose --env-file .env -f dashboard_visualization/docker-compose.superset.yml restart
   .\.venv\Scripts\python.exe dashboard_visualization\setup_superset.py --pg-host host.docker.internal --verify-only
   ```

## Phase 5: Automated Superset Dashboard

Provision **AtmoSync – Smart Container Monitoring Dashboard** via the Superset REST API (`dashboard_visualization/create_dashboard.py`, idempotent):

```powershell
.\.venv\Scripts\python.exe dashboard_visualization\create_dashboard.py
```

- **KPI Charts:** `Total Sensor Readings` (`240`), `Active Containers` (`5`), `Containers with Statistical Anomalies` (`3`, statistical heuristic `|z-score| >= 2.0`, not confirmed spoilage), `Average Temperature (°C)` (`5.62`).
- **Analytical Charts:** `Temperature Trend (°C)`, `Humidity Trend (%)`, `Container-wise Temperature Comparison`, `Vibration Analysis by Container`, `Statistical Anomaly Comparison`, and `Container Health Summary`.
- **Native Filters:** `Container ID` (all charts), `Product` & `Route` (`mart_container_health_summary` charts), and `Time Range` (`fct_sensor_readings` charts).

## Limitations and Synthetic Data Disclaimer

- **Synthetic Dataset:** `sensor_readings.csv` contains 240 simulated hourly readings across five containers (`C001`–`C005`, 48 readings each) generated by `generate_data.py` for software testing and demonstration.
- **No Physical Hardware:** No physical IoT sensors or live transport hardware are connected to this pipeline.
- **Statistical Heuristic Only:** Anomaly detection compares each reading against an initial 12-reading baseline window per container using `|z-score| >= 2.0`. Statistical drift flags indicate anomalous sensor deviation and do **not** establish confirmed food spoilage or biological degradation.
- **Dashboard Filter Scope:** Due to normalized star-schema dataset relationships (`marts.fct_sensor_readings` does not duplicate `product` or `route` attributes), `Product` and `Route` native filters apply only to `mart_container_health_summary` summary charts, whereas `Container ID` filters all 10 charts.
- **Local Development Superset Setup:** Superset runs in a single container (`1` Gunicorn worker) with an embedded SQLite metadata database (`atmosync_superset_home`), which is sized for local development/evaluation rather than multi-user production deployment.

## Contributions & Credits

### Sania Maheen – Data Engineering, Streaming & Integration

- Python-based sensor data ingestion (`data_engineering/atmosync/ingest.py`, schema/type validation, UTC normalization).
- PostgreSQL database setup, schema hardening, unique constraints, and time-series indexing (`data_engineering/sql/001_add_constraints_and_indexes.sql`).
- Apache Kafka (KRaft) integration and topic provisioning (`data_engineering/docker-compose.yml`, `data_engineering/atmosync/kafka_config.py`, `data_engineering/atmosync/kafka_topics.py`).
- Real-time streaming pipeline using independent Kafka producer and consumer (`data_engineering/atmosync/producer.py`, `data_engineering/atmosync/consumer.py`) with Dead Letter Queue (DLQ) routing.
- Duplicate handling and idempotent ingestion (`ON CONFLICT DO NOTHING` and manual Kafka offset commits after PostgreSQL transactions).
- Data validation and automated testing (`data_engineering/atmosync/validate.py`, `data_engineering/tests/test_ingestion.py`, `data_engineering/tests/test_kafka_pipeline.py`).
- dbt Core setup and SQL data transformations (`dbt_transformations/`).
- Staging, intermediate, and mart models (`stg_sensor_readings`, `int_container_telemetry_enriched`, `int_container_baseline_drift`, `dim_containers`, `fct_sensor_readings`, `mart_container_health_summary`) plus dbt quality tests.
- Statistical baseline and anomaly-detection logic (initial 12-reading baseline per container and `|z-score| >= 2.0` heuristic flagging).
- End-to-end integration of Python, Apache Kafka, PostgreSQL, and dbt Core, along with independent completion of all backend integration tasks.
- Project testing, pipeline validation, troubleshooting, and technical documentation.

---

### Vignesh – Dashboard & Data Visualization

- Apache Superset dashboard development (`AtmoSync – Smart Container Monitoring Dashboard`).
- Dashboard layout and configuration (KPI row, time-series trend row, container comparison rows, health summary table, and methodology disclaimer).
- Data visualization and chart development (4 KPI cards, 2 time-series line charts, 3 comparison bar charts, and 1 health summary table).
- Dashboard filters and interactive functionality (native filters for Container ID, Product, Route, and Time Range).
- Visual presentation of container telemetry (`temperature_c`, `humidity_pct`, `vibration_g`) and statistical anomaly metrics.
- Original synthetic dataset and data-generation script (`sensor_readings.csv` and `generate_data.py`).

---

## Week 3: Spoilage-Risk Analytics, Mock Market Arbitrage & Pipeline Reliability

Building on the Week 1–2 ingestion, Kafka streaming, dbt Core, and baseline Superset foundation, Week 3 adds streaming isolation tests, heuristic container spoilage-risk modeling, transparent **MOCK DATA** alternative-market arbitrage evaluation, and dashboard completion across all `5` containers (`C001`–`C005`).

### 1. Kafka Streaming Reliability & Isolated Integration Testing

- Added CLI `logging.basicConfig` configuration in [`data_engineering/atmosync/producer.py`](data_engineering/atmosync/producer.py) and [`data_engineering/atmosync/consumer.py`](data_engineering/atmosync/consumer.py).
- Isolated `test_end_to_end_kafka_csv_replay_preserves_240_rows` in [`data_engineering/tests/test_kafka_pipeline.py`](data_engineering/tests/test_kafka_pipeline.py) onto a temporary Kafka topic so test runs leave zero consumer lag on production `sensor.readings` and preserve all `245` validated PostgreSQL rows (`240` baseline CSV rows + `5` live Kafka ticks from December 8, 2026).

### 2. Python Spoilage-Risk & Mock Arbitrage Engine (`analytics.py`)

[`data_engineering/atmosync/analytics.py`](data_engineering/atmosync/analytics.py) maintains exact numeric and classification parity (`ROUND_HALF_UP`) with the dbt PostgreSQL marts:

- **Spoilage-Risk Heuristic (`assess_container_risk`):**
  - Uses each container's initial `12`-reading baseline (`mean` and `STDDEV_SAMP`) and trailing `12`-reading ordinary-least-squares temperature slope (`compute_linear_slope`).
  - Computes composite `spoilage_risk_score` (`0–100`) and classifies `risk_status` as `NORMAL`, `WATCH`, or `HIGH_RISK`.
  - Calculates heuristic `estimated_hours_to_critical_temp` via linear thermal projection capped at `168.0` hours when `temp_slope_c_per_hr >= 0.02 °C/hr` (`0.0` if already at or above critical temperature; `None` when cooling/stable). **Disclaimer:** This is a thermal-drift heuristic and **not** a biologically validated shelf-life prediction.
- **Mock Market Arbitrage (`evaluate_arbitrage`):**
  - Evaluates alternative destinations using mock reference parameters (`standard_payload_kg`, `orig_market_price_inr_per_kg`, `salvage_value_ratio_if_at_risk`, `alternative_market_price_multiplier`, `alternative_distance_km`, `reroute_cost_per_km_inr`, `diversion_handling_fee_inr`):
    - `Original Market Revenue = Base Value * preservation_factor` (`salvage_value_ratio_if_at_risk` if `HIGH_RISK`, `0.85` if `WATCH`, `1.00` if `NORMAL`)
    - `Alternative Market Revenue = Base Value * alternative_market_price_multiplier`
    - `Additional Rerouting Cost = (alternative_distance_km * reroute_cost_per_km_inr) + diversion_handling_fee_inr`
    - `Net Potential Benefit = Alternative Market Revenue − Original Market Revenue − Additional Rerouting Cost`
  - All pricing, distance, cost, and revenue fields carry explicit **`MOCK DATA`** disclaimers (`is_mock_data = true`).
- **Dataset-State Consistency (`240` CSV vs. `245` DB):** On the historical `240`-row CSV ending `2026-11-25T16:00:00Z` (`10.22 °C` on `C002`), `C002` evaluates as `HIGH_RISK` (`score=87.99`, mock net benefit `₹303,280.00`, `RECOMMENDED`). On the live `245`-row PostgreSQL table (including December 8 Kafka readings with `C002` at `6.94 °C`), `C002` shifts to `WATCH` (`score=17.90`, mock net benefit `₹51,280.00`, `MONITOR`) alongside `C001` (`WATCH`, `₹231,730.00`, `MONITOR`). Both datasets achieve 100% Python/SQL parity (`test_python_and_postgresql_marts_exact_parity`).

### 3. Advanced dbt Seeds, Models & Validation Tests (`dbt_transformations/`)

- **Mock Reference Seeds (`dbt_transformations/seeds/`):** Added [`mock_commodity_market_profiles.csv`](dbt_transformations/seeds/mock_commodity_market_profiles.csv), [`mock_rerouting_corridors.csv`](dbt_transformations/seeds/mock_rerouting_corridors.csv), and [`_seeds.yml`](dbt_transformations/seeds/_seeds.yml).
- **Risk & Arbitrage Models:**
  - `intermediate.int_container_spoilage_risk` (view): Joins mock thermal limits and computes PostgreSQL `REGR_SLOPE` temperature slopes, heuristic hours to critical temperature, and `spoilage_risk_score`.
  - `marts.mart_at_risk_containers` (table): Operational spoilage-risk scorecard combining `int_container_spoilage_risk` and `mart_container_health_summary`.
  - `marts.mart_market_arbitrage` (table): Mock alternative-market vs. original-market revenue, rerouting distance/travel time/cost, net potential benefit (`INR`), and `rerouting_feasibility` (`RECOMMENDED`, `MONITOR`, `NOT_NEEDED`).
- **Data Quality Tests (`104` total data tests = `99` schema + `5` singular):** Added [`assert_spoilage_risk_invariants.sql`](dbt_transformations/tests/assert_spoilage_risk_invariants.sql), [`assert_arbitrage_net_benefit_formula.sql`](dbt_transformations/tests/assert_arbitrage_net_benefit_formula.sql), and [`assert_arbitrage_feasibility_and_mock_labels.sql`](dbt_transformations/tests/assert_arbitrage_feasibility_and_mock_labels.sql) alongside schema tests in `_int_models.yml` and `_marts_models.yml`.

### 4. Week 3 Dashboard Completion & Enhancements

Building on Vigneshwar's initial Week 3 Superset dashboard implementation, missing analytical components and marts integrations were completed in [`dashboard_visualization/create_dashboard.py`](dashboard_visualization/create_dashboard.py) by wiring `marts.mart_at_risk_containers` and `marts.mart_market_arbitrage`, adding spoilage-risk and mock arbitrage visualizations, and keeping dashboard reruns idempotent.

---

## Week 4: PostgreSQL Optimization, dbt Automation, Alerting & Superset RBAC

Week 4 finalizes production-style PostgreSQL optimization (in place of Snowflake), scheduled dbt execution, deduplicated risk + mock arbitrage alerting, Superset Viewer/Analyst RBAC, and the expanded `17`-chart / `6`-filter dashboard. For full operational details, see [`docs/PROJECT_GUIDE.md`](docs/PROJECT_GUIDE.md).

### 1. PostgreSQL 16 Index Optimization & Materialized View (Instead of Snowflake Clustering)

Because AtmoSync uses **PostgreSQL 16** (managed via DBeaver / `psql`) rather than Snowflake, Snowflake clustering keys and Snowflake materialized views are replaced by native PostgreSQL optimization equivalents:

- **Raw Telemetry Indexes & Materialized View ([`data_engineering/sql/002_optimize_indexes_and_matviews.sql`](data_engineering/sql/002_optimize_indexes_and_matviews.sql)):**
  - Covering B-tree index `idx_sensor_readings_ts_container_cover` on `(timestamp_utc DESC, container_id) INCLUDE (temperature_c, humidity_pct, vibration_g)` enabling `Index Only Scan`.
  - Expression index `idx_sensor_readings_product_lower_ts` on `(LOWER(TRIM(product)), container_id, timestamp_utc DESC)`.
  - Pre-joined materialized view `marts.mv_container_risk_overview` backed by unique index `ux_mv_container_risk_container_id` to support lock-free concurrent refreshes.
- **Persistent dbt Indexes & Auto-Refresh Hook:**
  - Configured native dbt `indexes=` B-tree definitions inside [`fct_sensor_readings.sql`](dbt_transformations/models/marts/fct_sensor_readings.sql), [`mart_at_risk_containers.sql`](dbt_transformations/models/marts/mart_at_risk_containers.sql), and [`mart_market_arbitrage.sql`](dbt_transformations/models/marts/mart_market_arbitrage.sql), plus partial anomaly index `idx_fct_sensor_anomaly_true` (`WHERE is_statistical_drift_anomaly IS TRUE`) via `post_hook`, ensuring indexes survive repeated `dbt run` rebuilds.
  - Added [`dbt_transformations/macros/refresh_optimization_matview.sql`](dbt_transformations/macros/refresh_optimization_matview.sql) invoked by `on-run-end` in [`dbt_transformations/dbt_project.yml`](dbt_transformations/dbt_project.yml) to execute `REFRESH MATERIALIZED VIEW CONCURRENTLY` and `ANALYZE` automatically after `dbt run` / `dbt build`.
- **Benchmark Utility ([`data_engineering/atmosync/optimize_db.py`](data_engineering/atmosync/optimize_db.py)):** Applies indexes/matview idempotently and measures `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` timings (`0.122 ms` `Index Only Scan` vs. `0.304 ms` forced `Seq Scan` on `public.sensor_readings`; `0.016 ms` on `marts.mv_container_risk_overview`).

### 2. dbt Automation & Windows Task Scheduler Example (`dbt_transformations/automate_dbt.py`)

- [`dbt_transformations/automate_dbt.py`](dbt_transformations/automate_dbt.py) sequentially executes `seed` → `run` → `test` through `run_dbt.py` (loading `.env` without exposing secrets), logs stdout/stderr to `dbt_transformations/logs/automation.log`, writes JSON telemetry to `dbt_transformations/logs/last_automation_run.json`, and exits non-zero on step failure. `pytest` dry-run tests isolate logs via `tmp_path` so production logs and telemetry are never overwritten.
- **Windows Task Scheduler – Local Configuration Example (`AtmoSync_dbt_Automation`):** Windows Task Scheduler registrations are local to each machine and must be created individually after cloning by replacing `<PROJECT_ROOT>` with your actual repository path and `<WINDOWS_USERNAME>` with your local Windows user account:
  - **Schedule:** Daily at `09:00:00` local time (`Interactive` logon, least-privileged `Limited` run level).
  - **Program/Executable:** `<PROJECT_ROOT>\.venv-dbt\Scripts\python.exe`
  - **Arguments:** `<PROJECT_ROOT>\dbt_transformations\automate_dbt.py`
  - **Start in (Working Directory):** `<PROJECT_ROOT>`
  - **Preconditions:** Docker Desktop / PostgreSQL (`atmosync-postgres` on `127.0.0.1:5432`) must be running and the Windows machine powered on with `<WINDOWS_USERNAME>` signed in.

### 3. Risk & Mock Arbitrage Alerting, Deduplication & Logging (`data_engineering/atmosync/alerts.py`)

- **Dual Alert Evaluation:**
  - **Risk Alerts (`ALERT_ENABLE_RISK`):** Evaluates `HIGH_RISK`, `spoilage_risk_score >= ALERT_MIN_RISK_SCORE` (`50.0`), `estimated_hours_to_critical_temp <= ALERT_MAX_HOURS_TO_CRITICAL` (`24.0`), `|latest_temp_zscore| >= ALERT_MIN_ABS_ZSCORE` (`2.0`), and optional `ALERT_ALLOW_WATCH`.
  - **Mock Arbitrage Alerts (`ALERT_ENABLE_ARBITRAGE`):** Consumes `analytics.analyze_fleet(records)`, triggering when `container_id` and `alternative_destination` are present, financials are finite/non-negative, `rerouting_feasibility` matches `ALERT_ELIGIBLE_FEASIBILITIES` (`RECOMMENDED,MONITOR`), and `net_potential_benefit_inr > 0` & `>= ALERT_MIN_ARBITRAGE_BENEFIT_INR` (`25000.0`). Zero/negative benefits, missing destinations, invalid financial values, and ineligible opportunities are ignored; payloads clearly tag outputs as **`MOCK DATA`**.
- **Independent Deduplication & Safety Hardening:**
  - Deduplicates risk alerts (`state[container_id]`) independently from arbitrage alerts (`state["arbitrage:{container_id}"]`) in `data_engineering/logs/alert_state.json`, appends alerts to `data_engineering/logs/alerts.jsonl`, and exposes separate `suppressed_risk_duplicates`, `suppressed_arbitrage_duplicates`, and combined `suppressed_duplicates` counters.
  - `_load_state()` returns `{}` safely on missing, empty, invalid JSON, or non-dictionary JSON files without altering the original file; `--dry-run` skips JSONL writes, state updates, external dispatch, and blocks `--reset-state` from deleting `alert_state.json`.
  - **External Notification Status:** `dispatch_slack_alert()` and `dispatch_email_alert()` are implemented and unit-tested using `unittest.mock` ([`data_engineering/tests/test_alerts_and_automation.py`](data_engineering/tests/test_alerts_and_automation.py)). **Live Slack webhook and SMTP email delivery have not been verified** because external notification credentials are not configured in `.env` (see placeholders in [`.env.example`](.env.example)).

### 4. Superset Viewer / Analyst RBAC & Final `17`-Chart / `6`-Filter Dashboard

- **RBAC Configuration ([`dashboard_visualization/setup_superset.py`](dashboard_visualization/setup_superset.py)):**
  - Configures `SUPERSET_ADMIN_USERNAME` from `.env` (fallback `"admin"`), preserves Admin access, registers all `5` `marts` datasets, and manages two scoped custom roles:
    - **`AtmoSync Viewer` (`35` permissions):** `30` read-only permissions from `VIEWER_READ_ONLY_PERMISSIONS` + `5` explicit `marts` `datasource_access` permissions (including `can_write` on `DashboardFilterStateRestApi` strictly for interactive filter state while barring Dashboard/Chart/Dataset/Database/SavedQuery writes, SQL Lab, User/Role management, and `all_datasource_access`/`all_database_access`).
    - **`AtmoSync Analyst` (`68` permissions):** `30` base read-only + `32` `ANALYST_EXTRA_PERMISSIONS` + `1` `schema_access` (`[AtmoSync PostgreSQL].[marts]`) + `5` `marts` `datasource_access` permissions.
  - `--verify-only` checks all required permissions, exact `marts` dataset grants, and absence of `FORBIDDEN_VIEWER_PERMISSIONS`.
- **Dashboard Expansion ([`dashboard_visualization/create_dashboard.py`](dashboard_visualization/create_dashboard.py)):**
  - Expands **AtmoSync – Smart Container Monitoring Dashboard** to **`17` charts** and **`6` native filters** (`Container ID`, `Commodity (Product)`, `Destination`, `Route`, `Risk Status`, `Time Range`), with localhost `ProxyHandler({})` support and `HISTORICAL_TREND_WINDOW = "2026-11-23T00:00:00 : 2026-11-26T00:00:00"` on `Temperature Trend (°C)` and `Humidity Trend (%)` so the 5 December 8 Kafka readings preserve 48-hour chart readability without modifying database rows or the `245`-reading KPIs.
  - Validated by [`data_engineering/tests/test_superset_scripts.py`](data_engineering/tests/test_superset_scripts.py).

### 5. Week 3 & Week 4 Verification Commands (Run From `<PROJECT_ROOT>`)

```powershell
# Run full Python test suite (35 tests across Weeks 1–4)
.\.venv\Scripts\python.exe -m pytest -v

# Run dbt automation (seed -> run -> test + matview refresh)
.\.venv-dbt\Scripts\python.exe dbt_transformations\automate_dbt.py

# Apply & benchmark PostgreSQL optimization indexes and materialized view
.\.venv\Scripts\python.exe -m data_engineering.atmosync.optimize_db --apply --benchmark

# Run non-destructive risk & mock arbitrage alert dry runs
.\.venv\Scripts\python.exe -m data_engineering.atmosync.alerts --source db --dry-run
.\.venv\Scripts\python.exe -m data_engineering.atmosync.alerts --source csv --csv sensor_readings.csv --dry-run

# Verify Superset RBAC roles and sync the 17-chart / 6-filter dashboard
.\.venv\Scripts\python.exe dashboard_visualization\setup_superset.py --pg-host host.docker.internal --verify-only
.\.venv\Scripts\python.exe dashboard_visualization\create_dashboard.py
```

---

## Week 3 & Week 4 Screenshots

![PostgreSQL 245 Validated Readings](screenshots/17_postgresql_245_readings.png)
*PostgreSQL 16 `public.sensor_readings` showing `245` validated rows across `5` containers (`240` baseline CSV rows + `5` live Kafka ticks).*

![Kafka Producer and Consumer Replay](screenshots/18_kafka_producer_consumer.png)
*Idempotent Kafka replay output (`consumed=245`, `valid=245`, `inserted=0`, `skipped_duplicates=245`, `dlq=0`, `committed_batches=5`).*

![Final Extended Superset Dashboard](screenshots/12_final_superset_dashboard.png)
*Final `AtmoSync – Smart Container Monitoring Dashboard` displaying `17` charts, `6` native filters, spoilage-risk indicators, and mock arbitrage analysis.*

![Dashboard 7 KPI Cards (245 Readings)](screenshots/13_dashboard_kpis_245_readings.png)
*Seven KPI cards across `245` PostgreSQL readings (`5` active containers, `5.61 °C` avg temp, `69.02%` avg humidity, `3` anomaly containers, `2` at-risk `WATCH` containers, `283,010` Mock INR total arbitrage opportunity).*

![Corrected Temperature Trend](screenshots/23_temperature_trend_corrected.png)
*`Temperature Trend (°C)` scoped to `2026-11-23T00:00:00 : 2026-11-26T00:00:00` displaying all `240` historical hourly points across 5 containers cleanly.*

![Corrected Humidity Trend](screenshots/24_humidity_trend_corrected.png)
*`Humidity Trend (%)` scoped to the November 23–25, 2026 UTC historical hourly telemetry window.*

![Container-wise Spoilage Risk Score](screenshots/14_spoilage_risk_score_chart.png)
*Heuristic container-wise `spoilage_risk_score` (`0–100`) comparison across `C001`–`C005`.*

![At-Risk Containers and Spoilage Indicators](screenshots/15_at_risk_containers_table.png)
*`marts.mart_at_risk_containers` operational table displaying `risk_status`, `spoilage_risk_score`, `temp_slope_c_per_hr`, `estimated_hours_to_critical_temp`, and `risk_reason`.*

![Market Arbitrage and Rerouting Opportunities (Mock Data)](screenshots/16_market_arbitrage_opportunities.png)
*`marts.mart_market_arbitrage` comparison table showing original vs. mock alternative destinations, rerouting distance/time, net benefit (`Mock INR`), and feasibility.*

![Superset RBAC Roles](screenshots/22_superset_rbac_roles.png)
*Apache Superset role inventory displaying `Admin`, `AtmoSync Analyst`, and read-only `AtmoSync Viewer`.*

![Historical Risk Alert Execution and Deduplication](screenshots/21_alert_execution_deduplication.png)
*Historical risk-alert CLI run demonstrating JSONL alert logging and duplicate suppression (captured prior to Week 4 arbitrage alerting, separate suppression counters, and `--dry-run --reset-state` safety updates).*

---

## Verified Week 3 & Week 4 Test Results

- **PostgreSQL Data Integrity (`validate.py`):** `245` validated rows in `public.sensor_readings` (`49` per container, zero NULLs, zero duplicates).
- **Python Test Suite (`pytest -v`):** `35 passed in 6.84s` (`0` failed, `0` skipped — covering CSV ingestion, isolated Kafka KRaft + DLQ integration, spoilage risk, mock arbitrage, Python/SQL parity, risk + arbitrage alerts, dry-run/reset safety, malformed state hardening, automation log isolation, optimization SQL, and Superset RBAC/dashboard scripts).
- **dbt Core Automation (`automate_dbt.py` / `AtmoSync_dbt_Automation`):** `2/2` seeds, `9/9` models, and `104` data tests (`Done. PASS=104 WARN=1 ERROR=0 SKIP=0 NO-OP=0 TOTAL=105`, consisting of `103` passing data tests + `1` passing `on-run-end` matview refresh hook + `1` expected `WARN 5` in `assert_hourly_reading_continuity_per_container` from the Nov 25 → Dec 8 timestamp gap); Task Scheduler manual run recorded `LastTaskResult: 0` (`overall_status: "SUCCESS"`).
- **PostgreSQL `EXPLAIN ANALYZE` (`optimize_db.py --apply --benchmark`):** `0.122 ms` (`Index Only Scan`) vs. `0.304 ms` (`Seq Scan`) on `public.sensor_readings`; `0.016 ms` on `marts.mv_container_risk_overview`.
- **Superset RBAC & Dashboard (`setup_superset.py --verify-only` & `create_dashboard.py`):** `5/5` `marts` datasets, `17` live charts, `6` native filters, `AtmoSync Viewer` (`35` permissions), and `AtmoSync Analyst` (`68` permissions) verified.

---

## Week 3 & Week 4 Contributions

- **Vigneshwar:** Created the initial Week 3 Superset dashboard implementation (initial KPI cards, baseline telemetry visualizations, dashboard layout, and initial filters).
- **Sania Maheen:** Completed missing components in the initial dashboard implementation and developed subsequent enhancements, including spoilage-risk analytics, market arbitrage visualizations, dynamic dataset handling and filter refinements, final dashboard expansion to `17` charts and `6` filters (`create_dashboard.py`), and Week 4 `AtmoSync Viewer` / `AtmoSync Analyst` RBAC (`setup_superset.py`). Also handled Week 3–4 Data Engineering, Kafka streaming reliability, dbt spoilage-risk and mock arbitrage marts/tests (`analytics.py`, `int_container_spoilage_risk`, `mart_at_risk_containers`, `mart_market_arbitrage`), Week 4 PostgreSQL index/materialized-view optimization (`optimize_db.py`, `002_optimize_indexes_and_matviews.sql`, `refresh_optimization_matview.sql`), dbt automation (`automate_dbt.py`), and risk/arbitrage alerting (`alerts.py`), along with automated tests and documentation.
