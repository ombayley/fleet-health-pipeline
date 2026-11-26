/*
Question: What does voltage look like in the hours before each device's first invalid reading?
Approach: Take each mote's first invalid timestamp (stats_at_fail_ts), keep its readings in the
          hours_before_fail window before it, and average voltage per hour counted back from
          failure (0 = the last hour before failure). lag() gives the hour-on-hour change.
          Motes that never failed are excluded.
Finding:  TODO
*/
WITH
before_fail AS (
    SELECT
        r.moteid,
        f.fail_ts,
        r.voltage,
        floor(extract(EPOCH FROM f.fail_ts - r.reading_ts) / 3600)::int AS hours_before_fail
    FROM {{ ref('stg_readings') }} AS r
    INNER JOIN {{ ref('stats_at_fail_ts') }} AS f
        ON r.moteid = f.moteid
    WHERE
        r.reading_ts < f.fail_ts
        AND r.reading_ts >= f.fail_ts - {{ var('hours_before_fail', 48) }} * interval '1 hour'
),

hourly AS (
    SELECT
        moteid,
        fail_ts,
        hours_before_fail,
        count(*)     AS n_readings,
        avg(voltage) AS mean_voltage
    FROM before_fail
    GROUP BY moteid, fail_ts, hours_before_fail
)

SELECT
    moteid,
    fail_ts,
    hours_before_fail,
    n_readings,
    round(mean_voltage::numeric, 3) AS mean_voltage,
    -- vs this mote's previous hour with readings; an hour with no readings makes this span longer
    round(
        (
            mean_voltage
            - lag(mean_voltage) OVER (PARTITION BY moteid ORDER BY hours_before_fail DESC)
        )::numeric,
        3
    )                               AS voltage_change
FROM hourly
ORDER BY moteid ASC, hours_before_fail DESC
