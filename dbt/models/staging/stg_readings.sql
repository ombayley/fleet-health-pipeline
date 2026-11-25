-- One row per sensor reading, as cleaned and flagged by Spark.
-- These columns are the contract with to_postgres.py; keep them in sync.
select
    reading_ts,
    moteid,
    temperature,
    humidity,
    light,
    voltage,
    is_valid,
    invalid_reason
from {{ source('raw', 'readings') }}
