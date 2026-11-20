# Sensor Autopsy — Roadmap

> A containerised PySpark + SQL pipeline that ingests raw IoT sensor telemetry, cleans it, and does root-cause analysis on why devices fail.

**Goal:** One working day. A reviewer can clone the repo, run `docker compose up`, and see clean tables, analysis queries and written findings.

**Stack:** Docker Compose · PySpark · PostgreSQL · SQL · dbt (stretch) · pytest

**Dataset:** Intel Berkeley Research Lab sensor data. It has about 2.3M readings from 54 sensor nodes (motes), with these fields: `date, time, epoch, moteid, temperature, humidity, light, voltage`.

---

## Target repo structure

```
sensor-autopsy/
├── docker-compose.yml
├── Dockerfile                 # PySpark job image
├── Makefile                   # make up / make run / make test / make down
├── .env.example
├── data/
│   ├── raw/                   # downloaded source (gitignored)
│   └── lake/                  # bronze / silver / gold parquet (gitignored)
├── src/
│   ├── ingest.py              # raw → bronze
│   ├── clean.py               # bronze → silver
│   ├── aggregate.py           # silver → gold
│   ├── load_postgres.py       # gold → Postgres
│   └── schemas.py
├── sql/
│   ├── 01_device_uptime.sql
│   ├── 02_failure_vs_voltage.sql
│   ├── 03_worst_devices.sql
│   ├── 04_neighbour_drift.sql
│   └── 05_data_quality_summary.sql
├── dbt/                       # stretch goal
├── tests/
│   └── test_clean.py
├── notebooks/
│   └── findings.ipynb         # charts for the README
├── docs/
│   └── architecture.png
└── README.md
```

---

## Phase 0: Setup (≈ 30 min)

- [ ] Create GitHub repo, `.gitignore` (data/, .env, __pycache__, .ipynb_checkpoints)
- [ ] Download dataset into `data/raw/` (script it: `scripts/get_data.sh`)
- [ ] Quick look at the raw file: row count, nulls, obvious garbage

**Done when:** the raw data is on disk and you've written down 3–4 data quality problems you spotted.

---

## Phase 1: Docker (≈ 1 hr)

- [ ] `docker-compose.yml` with two services:
  - `postgres` (postgres:16, healthcheck, named volume, env from `.env`)
  - `spark` (built from `Dockerfile`: python + pyspark + JDBC driver)
- [ ] `spark` waits on `postgres` healthcheck (`depends_on: condition: service_healthy`)
- [ ] Mount `./data` and `./src` into the spark container
- [ ] `Makefile` targets: `up`, `run`, `test`, `psql`, `down`
- [ ] Smoke test: Spark writes a 3-row DataFrame to Postgres over JDBC

**Done when:** `make up && make run` writes a test table you can query with `make psql`.

---

## Phase 2: PySpark pipeline (≈ 2.5 hrs)

### Bronze: `ingest.py`
- [ ] Read raw space-delimited file with an explicit schema (no inference)
- [ ] Combine `date` + `time` into a proper `timestamp`
- [ ] Add `ingested_at`, `source_file` metadata columns
- [ ] Write parquet partitioned by `date`

### Silver: `clean.py`
- [ ] Drop exact duplicates
- [ ] Remove rows with null / invalid `moteid` (dataset has bogus IDs > 54)
- [ ] Flag physically impossible values (e.g. temp > 60 °C or < -10 °C, humidity > 100 %)
   rather than deleting them: add `is_valid` + `invalid_reason` columns
- [ ] Window functions per `moteid` ordered by time:
  - `lag()` → time gap since last reading → flag dropouts (gap > N min)
  - rolling mean / stddev of temperature → flag outliers (|z| > 3)
- [ ] Write parquet partitioned by `date`

### Gold: `aggregate.py`
- [ ] `device_daily`: per mote per day: reading count, % valid, mean/min/max temp, mean voltage, max gap
- [ ] `device_lifetime`: per mote: first/last good reading, time-to-first-failure, voltage at failure
- [ ] `quality_summary`: counts by `invalid_reason`

### Load: `load_postgres.py`
- [ ] Write gold tables (and a sampled silver table) to Postgres via JDBC
- [ ] Add indexes on `moteid`, `date`

### Tests
- [ ] `tests/test_clean.py`: pytest with a local SparkSession and a small hand-built DataFrame:
  - impossible values get flagged
  - duplicate rows are removed
  - gap detection fires on a synthetic 30-min hole

**Done when:** `make run` runs all four steps end to end and `make test` passes.

---

## Phase 3: SQL analysis (≈ 1.5 hrs)

Each file has a comment header: **question → approach → finding**.

- [ ] `01_device_uptime.sql`: daily % of expected readings received per device (CTE + generate_series for expected slots)
- [ ] `02_failure_vs_voltage.sql`: voltage in the hours before each device's first invalid reading (window + `LAG`)
- [ ] `03_worst_devices.sql`: rank devices by invalid %, dropouts, drift (`RANK()`, `PERCENTILE_CONT`)
- [ ] `04_neighbour_drift.sql`: compare each mote to the median of all motes at the same hour; who drifts first?
- [ ] `05_data_quality_summary.sql`: breakdown of why rows were rejected

**Done when:** every query runs against Postgres and you've recorded one sentence of findings for each.

---

## Phase 4: dbt (stretch, ≈ 1 hr)

Skip if behind. The repo is complete without it.

- [ ] `dbt init` with `dbt-postgres`, profile pointing at the compose Postgres
- [ ] `sources.yml` on the gold tables
- [ ] 2–3 models: `stg_device_daily`, `fct_device_health`, `mart_failure_summary`
- [ ] Tests: `not_null`, `unique`, `accepted_values`, plus a custom range test on voltage
- [ ] `dbt docs generate` screenshot for the README
- [ ] Optional: add a `dbt` service to docker-compose

**Done when:** `dbt build` passes all tests.

---

## Phase 5: README & findings (≈ 1 hr): **the most important phase**

- [ ] One-line pitch + architecture diagram (raw → bronze → silver → gold → Postgres → SQL/dbt)
- [ ] Quickstart: three commands, nothing more
- [ ] **Findings** section with 2–3 charts, e.g.:
  - "Sensors begin reporting invalid temperatures once voltage drops below ~X V"
  - "Y % of raw readings were invalid; Z devices account for most of them"
  - "Mote N drifted from its neighbours ~H hours before failing outright"
- [ ] Design decisions: why flag rather than delete, why partition by date, why parquet
- [ ] "What I'd do next" (see below)

**Done when:** someone who reads only the README understands the problem, the pipeline and what you found.

---

## Future work (list in README, don't build)

- Orchestration with Airflow / Dagster
- Incremental loads instead of full refresh
- Streaming ingestion (Spark Structured Streaming / Kafka)
- CI: GitHub Actions running `make test` + `dbt build`
- Swap synthetic/public data for real self-driving-lab device logs

---

## Time budget

| Phase | Est. |
|---|---|
| 0. Setup | 0.5 h |
| 1. Docker | 1 h |
| 2. PySpark | 2.5 h |
| 3. SQL | 1.5 h |
| 4. dbt (stretch) | 1 h |
| 5. README | 1 h |
| **Total** | **7.5 h** |

**Short on time?** Cut in this order: dbt → neighbour drift query → Docker (fall back to DuckDB locally). Never cut the README findings.
