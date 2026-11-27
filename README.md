# fleet-health-pipeline

An end-to-end IoT telemetry ETL pipeline, built to show how the standard data-engineering tools
fit together: **PySpark** lands and cleans raw sensor data, **PostgreSQL** stores it, **dbt**
models it, **Soda** checks its quality, and **Docker** runs all of it. pandas could handle data
this size; the stack is deliberately the one you'd use at scale.

The question it answers: **how long do battery-powered sensors last, and why do they fail?**

## The data

The [Intel Berkeley Research Lab sensor data](https://www.kaggle.com/datasets/divyansh22/intel-berkeley-research-lab-sensor-data)
comes from 54 Mica2Dot motes with weather boards, spread around one floor of the Intel lab in
Berkeley. Each mote ran on batteries and reported over a TinyDB wireless mesh about every 31 s.

| | |
|---|---|
| Period | 28 Feb 2004 00:58 to 3 Apr 2004 16:51 (as stored in Postgres, UTC) |
| Readings | about 2.3M raw; 2,303,290 after cleaning |
| Devices | 54 motes, ids 1 to 54 |
| Source file | `data/raw/data.txt`, space separated, no header (`make get-data` downloads it) |

### Raw columns

| Column | Type | Meaning |
|---|---|---|
| `date`, `time` | string | Reading date and time; combined into `timestamp` in silver |
| `epoch` | int | Per-mote sequence number of the sample |
| `moteid` | int | Device id, 1 to 54; rows with a null or larger id are dropped in silver |
| `temperature` | double | °C |
| `humidity` | double | Relative humidity, %, temperature corrected |
| `light` | double | Lux |
| `voltage` | double | Battery voltage, V; falls from about 2.8 V as the battery drains |

### What is wrong with it

The raw data is messy on purpose, which is what makes it useful here:

- **Dying batteries corrupt readings.** Below about 2.3 V the temperature sensor over-reads, then
  pins at 122.15 °C. 17.4 % of all readings have an impossible temperature.
- **Packets go missing.** Healthy motes deliver only 60 to 67 % of the expected readings per day,
  and on some days the whole network drops to about 25 %.
- **Garbage packets:** occasional readings with voltage near 0 V or 18 V, humidity of -9,000 %,
  or null fields.
- **Exact duplicates and invalid mote ids**, which the silver step removes.

### How each layer treats it

| Layer | Where | What changes |
|---|---|---|
| Bronze | `data/lake/bronze/` parquet | Raw file with an explicit schema (`common/schema.py`); nothing dropped |
| Silver | `data/lake/silver/` parquet, partitioned by date | Adds `timestamp`. Drops exact duplicates and bad `moteid`s and logs both counts. Flags, never deletes, bad values: `is_valid` and `invalid_reason` (missing value, then temperature outside -10 to 60 °C, then humidity outside 0 to 100 %, then voltage outside 2.0 to 3.5 V; first match wins). Also adds `gap_s`, `is_dropout` (gap > 300 s) and `is_outlier` (rolling z-score > 3 on temperature) |
| `raw.readings` | Postgres | Silver loaded over JDBC |
| `analytics.*` | Postgres, built by dbt | Models below |

Thresholds live in `src/fleet_health_pipeline/common/config.py` and the `vars` in
`dbt/dbt_project.yml`; keep `min_voltage` in step with `Config.voltage_range`.

### dbt models (`analytics` schema)

| Model | Grain | What it holds |
|---|---|---|
| `stg_readings` | reading | The columns of `raw.readings` that dbt uses |
| `device_daily` | mote × day | Reading count, % valid, mean/min/max/median per channel |
| `device_lifetime` | mote | First reading date, battery fail date (median voltage < 2.0 V), quality fail date (< 50 % valid) |
| `stats_at_fail_ts` / `_date` | mote | Readings at the mote's first invalid reading (by timestamp / by day) |
| `quality_summary` | invalid reason | Count and % of readings per `invalid_reason` |
| `device_uptime` | mote × day | % of expected readings received, including days with none |
| `failure_vs_voltage` | mote × hour | Mean voltage in each of the 48 hours before the first invalid reading |
| `neighbour_drift` | mote | % of readings outside the fleet's hourly Tukey fences, per channel |
| `worst_devices` | mote | Ranks on % invalid, dropouts per day and drift, plus an overall rank |

## Findings

From `notebooks/mote_lifetimes.ipynb` and `notebooks/mote_failures.ipynb`:

- **Median useful life is 24 days** (first reading to the first day with < 50 % valid readings).
  The fleet fails almost together, between 21 and 25 Mar.
- **Median reporting life is 32 days.** Motes keep transmitting bad data for about a week after
  they stop being useful, so "still reporting" does not mean "working".
- **Low battery causes most failures.** 40 of 53 failing motes first fail by reading just over
  60 °C, at a median voltage of 2.29 V. Voltage drifts down slowly and crosses 2.35 V about a day
  before failure, so an alert there would give warning. The current 2.0 V battery rule fires
  about a week too late.
- **Missing-value failures are network events, not mote failures.** They hit five motes within
  hours of each other on 3 Mar and again on 16 Mar, and those motes carry on afterwards.

## Data source and credit

The data was collected by Peter Bodik, Wei Hong, Carlos Guestrin, Sam Madden, Mark Paskin and
Romain Thibaux at the Intel Berkeley Research Lab, and is published at
[db.csail.mit.edu/labdata](http://db.csail.mit.edu/labdata/labdata.html). This repo downloads
it from the Kaggle mirror linked above and does not redistribute it. The floor plan in
`docs/lab.png` comes from the same page; `docs/mote_coords.csv` (pixel positions on that image)
was made for this repo.

## Architecture

```
data/raw/data.txt
   │  PySpark: to_bronze.py       explicit schema
   ▼
data/lake/bronze/  (parquet)
   │  PySpark: to_silver.py       dedupe, flag invalid values, gaps, outliers
   ▼
data/lake/silver/  (parquet)
   │  PySpark: to_postgres.py     JDBC
   ▼
Postgres  raw.readings ──► dbt: staging ──► marts, insights (analytics schema)
             │                                   │
             └──────────── Soda checks ──────────┘
```

## Quickstart

```bash
cp .env.example .env
make up        # Postgres + pipeline container
make smoke     # proves Spark can write to Postgres
make get-data  # download the dataset into data/raw/
make run       # raw -> bronze -> silver -> Postgres
make soda      # checks on raw.readings
make dbt       # build + test the dbt models
make soda-marts
```

Run `make psql` to open a SQL shell, or `make show m=<model>` to preview a model. The notebooks
run on the host against the published Postgres port: `uv sync`, then open them in Jupyter.

## Layout

| Path | What lives there |
|---|---|
| `src/fleet_health_pipeline/` | PySpark jobs `to_bronze.py` → `to_silver.py` → `to_postgres.py`, plus `common/` (config, schema, session, logging) |
| `dbt/` | dbt project: `models/staging`, `models/marts`, `models/insights` (the SQL investigations) |
| `soda/` | Soda connection config and `checks/` |
| `scripts/` | Dataset download and the Spark → Postgres smoke test |
| `tests/` | pytest |
| `notebooks/` | Reports and charts over the `analytics` schema; logic lives in `src/` and dbt |

## Development

```bash
uv sync
uv run ruff format . && uv run ruff check --fix .
uv run mypy src
uv run pytest -q
```
