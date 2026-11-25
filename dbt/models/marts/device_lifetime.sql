/*
One row per mote: how long it ran before failing.
Battery failure: first reading with voltage below min_voltage. Uses voltage directly because
invalid_reason keeps only the first matching reason, and dying motes usually trip temperature first.
Quality failure: first day with pct_valid below min_pct_valid.
Null fail columns mean the mote never failed.
*/
WITH
    readings AS (
        SELECT
            moteid,
            min(reading_ts) AS first_reading_ts,
            max(reading_ts) FILTER (WHERE is_valid) AS last_valid_reading_ts,
            min(reading_ts) FILTER (
                WHERE voltage < {{ var('min_voltage') }}
            ) AS battery_fail_ts

        FROM {{ ref('stg_readings') }}
        GROUP BY moteid
    ),
    quality AS (
        SELECT moteid, min(reading_date) AS quality_fail_date
        FROM {{ ref('device_daily') }}
        WHERE pct_valid < {{ var('min_pct_valid') }}
        GROUP BY moteid
    )

SELECT
    r.*,
    q.quality_fail_date,
    round(extract(epoch from r.battery_fail_ts - r.first_reading_ts) / 86400, 2) as days_to_battery_fail,
    q.quality_fail_date - r.first_reading_ts::date                               as days_to_quality_fail
FROM readings r
LEFT JOIN quality q USING (moteid)
