/*
View the status of the mote at the first invalid flag by DATE
*/
WITH
fail_dates AS (
    SELECT
        moteid,
        min(reading_date)
            AS first_reading_date,
        min(reading_date) FILTER (WHERE mean_voltage < {{ var('min_voltage') }})
            AS battery_fail_date,
        min(reading_date) FILTER (WHERE pct_valid < {{ var('min_pct_valid') }})
            AS quality_fail_date
    FROM {{ ref('device_daily') }}
    GROUP BY moteid
)

SELECT

    f.moteid,
    r.median_temp_all                               AS temperature,
    r.median_humidity_all                           AS humidity,
    r.median_light_all                              AS light,
    r.median_voltage_all                            AS voltage,
    least(f.quality_fail_date, f.battery_fail_date) AS fail_date,
    CASE
        WHEN f.battery_fail_date <= f.quality_fail_date THEN 'battery'
        WHEN f.quality_fail_date < f.battery_fail_date THEN 'quality'
        WHEN f.battery_fail_date IS NOT NULL THEN 'battery'
        WHEN f.quality_fail_date IS NOT NULL THEN 'quality'
    END                                             AS fail_type

FROM fail_dates AS f
LEFT JOIN {{ ref('device_daily') }} AS r
    ON f.moteid = r.moteid AND least(f.quality_fail_date, f.battery_fail_date) = r.reading_date
