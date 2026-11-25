# Tutorial: building the pipeline

This guide picks up where the scaffold stops. Each step says what to build, which tool owns it,
and how to tell when it's done. Do the steps in order, because each one feeds the next.

## How the pieces fit

| Tool | Job here | Why this tool |
|---|---|---|
| **Docker Compose** | Runs Postgres plus one `pipeline` container that holds Spark, dbt and Soda | Same environment on every machine; `make` targets just `docker compose exec` |
| **PySpark** | Gets data *into* the warehouse: raw file → bronze → silver parquet → Postgres | File-based, schema-on-read work that's too big or messy for SQL |
| **PostgreSQL** | The warehouse. `raw` schema = what Spark loaded; `analytics` schema = what dbt builds | Stand-in for Snowflake/BigQuery |
| **dbt** | Everything *inside* the warehouse: staging views, mart tables, tests, docs | Version-controlled, tested SQL with lineage |
| **Soda** | Data quality checks on tables (row counts, missing values, ranges, freshness) | Checks that run separately from transforms, so a bad load can be caught and blocked |

This is the **ELT** pattern. Spark does the heavy extract/clean work and loads into the warehouse.
dbt then transforms inside it. Aggregation happens in dbt, not in Spark, because that's where most
teams keep business logic.

Useful commands:

```bash
make up / make down     # start / stop the stack
make psql               # SQL shell in Postgres
docker compose exec pipeline bash   # shell inside the pipeline container
```

## Already done

- [x] `docker compose` stack: Postgres 16 (healthcheck, named volume) + pipeline image (Python 3.12, Java 17, Postgres JDBC driver)
- [x] `make smoke`: Spark writes a 3-row table to Postgres over JDBC
- [x] dbt project connected (`dbt debug` passes) with a `raw.readings` source and a `stg_readings` model
- [x] Soda connected (`soda test-connection` passes) with starter checks on `raw.readings`
- [x] Dataset download script (`make data`)

## Step 1: Look at the raw data (≈ 30 min)

Run `make data`, then explore `data/raw/data.txt` in `notebooks/` using a sample (for example,
the first 100k lines).

- [ ] Row count, nulls per column, value ranges
- [ ] Write down 3–4 data quality problems you see (bogus mote IDs, impossible temperatures, gaps, duplicates…)

**Done when** you have that list. It drives steps 3 and 6.

## Step 2: Bronze with PySpark (`schema.py`, `to_bronze.py`)

- [ ] `schema.py`: define `RAW_SCHEMA` as a `StructType`. Never use `inferSchema` on 2.3M rows.
- [ ] `to_bronze.py`: read the space-delimited file with that schema
- [ ] Combine `date` + `time` into a single `timestamp`, and add `ingested_at` and `source_file`
- [ ] Write parquet to `data/lake/bronze/`, partitioned by date
- [ ] Give each module a `main()` and an `if __name__ == "__main__"` block so `make run` can call it

Hint: build the SparkSession once in a small helper that every step shares. The JDBC jar is
already on the classpath through `PYSPARK_SUBMIT_ARGS` in the Dockerfile.

## Step 3: Silver with PySpark (`to_silver.py`)

- [ ] Drop exact duplicates, and drop rows with null or out-of-range `moteid` (> 54). **Log how many rows you drop.**
- [ ] Flag, don't delete, impossible values: add `is_valid` and `invalid_reason`
- [ ] Window per `moteid` ordered by time:
  - `lag()` gives the gap since the last reading; flag dropouts (gap > N min)
  - rolling mean/stddev of temperature gives a z-score; flag outliers (|z| > 3)
- [ ] Put thresholds in `config.py`, not inline
- [ ] Write parquet to `data/lake/silver/`

**Tests** (`tests/test_clean.py`): use a local SparkSession and a hand-built 5–10 row DataFrame
to check that impossible values get flagged, duplicates are removed, and a synthetic 30-minute
hole triggers gap detection. Write them as pure functions (DataFrame in, DataFrame out) so they
can be tested without files.

## Step 4: Load into Postgres (`to_postgres.py`)

- [ ] Write silver to `raw.readings` over JDBC (copy `scripts/smoke_spark_postgres.py`)
- [ ] Columns must match `dbt/models/staging/stg_readings.sql`: `reading_ts, moteid, temperature, humidity, light, voltage, is_valid, invalid_reason`

**Done when** `make run` completes and `select count(*) from raw.readings;` works in `make psql`.

## Step 5: Model with dbt (`dbt/`)

Staging already exists. Build marts on top of it, replacing the old `aggregate.py`:

- [ ] `marts/device_daily.sql`: per mote per day: reading count, % valid, mean/min/max temp, mean voltage, max gap
- [ ] `marts/device_lifetime.sql`: per mote: first/last good reading, time to first failure, voltage at failure
- [ ] `marts/quality_summary.sql`: counts by `invalid_reason`
- [ ] Add tests in a `marts/_marts.yml`: `unique`, `not_null`, `accepted_values` on `invalid_reason`, and a voltage range test (`dbt_utils.accepted_range` needs a `packages.yml` and `dbt deps`)
- [ ] `docker compose exec pipeline dbt docs generate --project-dir dbt` and take a screenshot for the README

**Done when** `make dbt` passes.

## Step 6: Data quality with Soda (`soda/checks/`)

`readings.yml` has starter checks. Turn the problems from step 1 into checks:

- [ ] On `raw.readings`: valid ranges for temperature, humidity and voltage; duplicate checks; `freshness(reading_ts)` (historic data, so set a loose threshold or skip it)
- [ ] Add a `checks/marts.yml` for the `analytics` schema. This needs a second `data_source` in `configuration.yml` with `schema: analytics`.
- [ ] Choose which checks **warn** and which **fail**

Run order in a real pipeline: `make run` → `make soda` (gate the load) → `make dbt` → Soda on marts.

## Step 7: SQL analysis (`dbt/analyses/`)

Each file has a **question → approach → finding** header. Write each query against the dbt
models using `{{ ref('...') }}`. Running `dbt compile` renders them into `../data/hidden/target`,
which you can paste into `make psql`.

- [ ] `01_device_uptime.sql`: daily % of expected readings received per device (`generate_series`)
- [ ] `02_failure_vs_voltage.sql`: voltage in the hours before each device's first invalid reading
- [ ] `03_worst_devices.sql`: rank by invalid %, dropouts and drift (`RANK()`, `PERCENTILE_CONT`)
- [ ] `04_neighbour_drift.sql`: each mote compared with the median of all motes at the same hour
- [ ] `05_data_quality_summary.sql`: why rows were rejected
- [ ] Write one sentence of findings in each header

## Step 8: Findings in the README (the most important step)

- [ ] 2–3 charts from `notebooks/findings.ipynb`, for example "sensors report invalid temperatures once voltage drops below ~X V"
- [ ] Design decisions: why flag rather than delete, why partition by date, why parquet, why ELT
- [ ] A "What I'd do next" section (see below)

## Later: deliberately out of scope for now

Each of these is the next layer of a production setup. List them in the README; don't build them yet.

- **Orchestration** (Airflow / Dagster): replace `make run && make soda && make dbt` with a DAG
- **Cloud warehouse** (Snowflake / BigQuery): swap the dbt adapter and Soda data source
- **Cloud + IaC** (AWS / Azure, Terraform): object storage for the lake, managed Postgres
- **Kubernetes**: run the Spark jobs on a cluster
- **Incremental loads**: dbt `incremental` models instead of full refresh
- **Streaming**: Spark Structured Streaming / Kafka for live telemetry
- **CI**: add `dbt build` + `soda scan` against a throwaway Postgres in GitHub Actions
