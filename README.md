# fleet-health-pipeline

An end-to-end IoT telemetry ETL pipeline, built to show how the standard data-engineering tools
fit together: **PySpark** lands and cleans raw sensor data, **PostgreSQL** stores it, **dbt**
models it, **Soda** checks its quality, and **Docker** runs all of it.

The dataset is the [Intel Berkeley Research Lab sensor data](https://www.kaggle.com/datasets/divyansh22/intel-berkeley-research-lab-sensor-data):
about 2.3M readings from 54 Mica2Dot motes (timestamp, epoch, mote ID, temperature °C,
humidity %, light lux, voltage V). The goal is to find anomalies, sensor drift and missing data,
and to explain why devices fail. pandas could handle data this size; the stack is deliberately
the one you'd use at scale.

## Architecture

```
data/raw/data.txt
   │  PySpark: ingest.py          explicit schema, typed timestamp
   ▼
data/lake/bronze/  (parquet)
   │  PySpark: clean.py           dedupe, flag invalid values, gaps, outliers
   ▼
data/lake/silver/  (parquet)
   │  PySpark: load_postgres.py   JDBC
   ▼
Postgres  raw.readings ──► dbt: staging ──► marts (analytics schema)
             │                                   │
             └──────────── Soda checks ──────────┘
```

## Quickstart

```bash
cp .env.example .env
make up      # Postgres + pipeline container
make smoke   # proves Spark can write to Postgres
make data    # download the dataset into data/raw/
```

Then `make run`, `make dbt` and `make soda` run each stage. Run `make psql` to open a SQL shell.

## Layout

| Path | What lives there |
|---|---|
| `src/fleet_health_pipeline/` | PySpark jobs: `to_bronze.py` → `to_silver.py` → `load_postgres`, plus `schema.py` and `config` |
| `dbt/` | dbt project: `models/staging`, `models/marts`, `models/insights` (the SQL investigations) |
| `soda/` | Soda connection config and `checks/` |
| `scripts/` | Dataset download and the Spark → Postgres smoke test |
| `tests/` | pytest |
| `notebooks/` | Exploration and charts only; logic lives in `src/` |
| `docs/tutorial.md` | **What to build next, step by step** |

## Status

The scaffold works end to end (Docker, Spark → Postgres, dbt and Soda connections). The pipeline
steps are still TODO. See [docs/tutorial.md](docs/tutorial.md).

## Development

```bash
uv sync
uv run ruff format . && uv run ruff check --fix .
uv run mypy src
uv run pytest -q
```
