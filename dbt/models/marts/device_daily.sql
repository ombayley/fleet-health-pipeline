/*
Average readings per mote per day including a pct_valid as the percentage of
valid readings within the days window.
*/
SELECT
    moteid,
    reading_ts::date                                         AS reading_date,
    count(*)                                                 AS n_readings,
    round(100.0 * avg(is_valid::int), 1)                     AS pct_valid,
    avg(temperature) filter (WHERE is_valid)                 AS mean_temp,
    min(temperature) filter (WHERE is_valid)                 AS min_temp,
    max(temperature) filter (WHERE is_valid)                 AS max_temp,
    avg(voltage)     filter (WHERE is_valid)                 AS mean_voltage
FROM {{ ref('stg_readings') }}
GROUP BY moteid, reading_date
