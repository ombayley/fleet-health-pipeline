/*
Question: What daily % of expected readings did each device actually send?
Approach: generate_series builds every (mote, day) slot across the fleet's deployment window,
          left joined to device_daily so days with no readings show 0% instead of vanishing.
          Expected per day = seconds per day / reading_interval_seconds (motes sample every 31 s).
          The first and last days are partial, so they read low for every mote.
Finding:  TODO
*/
WITH
fleet_window AS (
    SELECT
        min(reading_date) AS first_date,
        max(reading_date) AS last_date
    FROM {{ ref('device_daily') }}
),

motes AS (
    SELECT DISTINCT moteid
    FROM {{ ref('device_daily') }}
),

expected_slots AS (
    SELECT
        m.moteid,
        gs.slot_ts::date AS reading_date
    FROM motes AS m
    CROSS JOIN fleet_window AS w
    CROSS JOIN generate_series(w.first_date, w.last_date, interval '1 day') AS gs (slot_ts)
)

SELECT
    e.moteid,
    e.reading_date,
    coalesce(d.n_readings, 0) AS n_readings,
    round(
        100.0 * coalesce(d.n_readings, 0) / (86400.0 / {{ var('reading_interval_seconds', 31) }}), 1
    )                         AS pct_expected
FROM expected_slots AS e
LEFT JOIN {{ ref('device_daily') }} AS d
    ON e.moteid = d.moteid AND e.reading_date = d.reading_date
ORDER BY e.moteid, e.reading_date
