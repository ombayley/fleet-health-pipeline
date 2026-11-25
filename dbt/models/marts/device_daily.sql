/*
Average readings per mote per day including a pct_valid as the percentage of
valid readings within the days window.
*/
SELECT
    moteid,
    reading_ts::date                                         AS reading_date,
    count(*)                                                 AS n_readings,
    round(100.0 * avg(is_valid::int), 1)                     AS pct_valid,
    -- temps
    avg(temperature) FILTER (WHERE is_valid)                 AS mean_temp,
    min(temperature) FILTER (WHERE is_valid)                 AS min_temp,
    max(temperature) FILTER (WHERE is_valid)                 AS max_temp,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY temperature) AS median_temp_all,
    -- voltages
    avg(voltage) FILTER (WHERE is_valid)                     AS mean_voltage,
    min(voltage) FILTER (WHERE is_valid)                     AS min_voltage,
    max(voltage) FILTER (WHERE is_valid)                     AS max_voltage,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY voltage)     AS median_voltage_all,
    -- humidity
    avg(humidity) FILTER (WHERE is_valid)                    AS mean_humidity,
    min(humidity) FILTER (WHERE is_valid)                    AS min_humidity,
    max(humidity) FILTER (WHERE is_valid)                    AS max_humidity,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY humidity)    AS median_humidity_all,
    -- light
    avg(light) FILTER (WHERE is_valid)                       AS mean_light,
    min(light) FILTER (WHERE is_valid)                       AS min_light,
    max(light) FILTER (WHERE is_valid)                       AS max_light,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY light)       AS median_light_all
FROM {{ ref('stg_readings') }}
GROUP BY moteid, reading_date
