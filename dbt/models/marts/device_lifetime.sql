/*
One row per mote: how long it ran before failing.
Battery failure: first reading with voltage below min_voltage. Uses voltage directly because
invalid_reason keeps only the first matching reason, and dying motes usually trip temperature first.
Quality failure: first day with pct_valid below min_pct_valid.
Null fail columns mean the mote never failed.
*/
WITH
fail_dates AS (
    SELECT
        moteid,
        min(reading_date)
            AS first_reading_date,
        min(reading_date) FILTER (WHERE median_voltage_all < {{ var('min_voltage') }})
            AS battery_fail_date,
        min(reading_date) FILTER (WHERE pct_valid < {{ var('min_pct_valid') }})
            AS quality_fail_date
    FROM {{ ref('device_daily') }}
    GROUP BY moteid
)

SELECT
    *,
    battery_fail_date - first_reading_date AS days_to_battery_fail,
    quality_fail_date - first_reading_date AS days_to_quality_fail
FROM fail_dates
