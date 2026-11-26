/*
Which devices are worst judged by invalid %, dropouts and drift?
Per mote, three metrics are calculated:
          - pct_invalid: % of readings flagged invalid
          - dropouts_per_day: gaps between readings longer than dropout_gap_minutes,
            per active day (normal spacing is ~33 s; 99% of gaps are under ~5 min)
          - pct_drift: % of temperature readings outside the fleet's hourly fences
            (neighbour_drift). Temperature only: voltage fences are too tight to mean much
            and light depends on where the mote sits.
          RANK() each metric (1 = worst), sum the ranks for an overall rank, and
          compare each metric to the fleet median (percentile_cont).
*/
WITH
readings AS (
    SELECT
        moteid,
        is_valid,
        reading_ts::date                                                            AS reading_date,
        reading_ts - lag(reading_ts) OVER (PARTITION BY moteid ORDER BY reading_ts) AS gap
    FROM {{ ref('stg_readings') }}
),

per_mote AS (
    SELECT
        moteid,
        count(*)                                   AS n_readings,
        count(DISTINCT reading_date)               AS n_active_days,
        round(100.0 * avg((NOT is_valid)::int), 1) AS pct_invalid,
        count(*) FILTER (
            WHERE gap > {{ var('dropout_gap_minutes', 10) }} * interval '1 minute'
        )                                          AS n_dropouts
    FROM readings
    GROUP BY moteid
),

metrics AS (
    SELECT
        p.moteid,
        p.n_readings,
        p.n_active_days,
        p.pct_invalid,
        p.n_dropouts,
        d.pct_temp_outlier                                AS pct_drift,
        round(p.n_dropouts::numeric / p.n_active_days, 2) AS dropouts_per_day
    FROM per_mote AS p
    LEFT JOIN {{ ref('neighbour_drift') }} AS d ON p.moteid = d.moteid
),

fleet AS (
    SELECT
        percentile_cont(0.5) WITHIN GROUP (ORDER BY pct_invalid)      AS median_pct_invalid,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY dropouts_per_day) AS median_dropouts_per_day,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY pct_drift)        AS median_pct_drift
    FROM metrics
),

ranked AS (
    SELECT
        m.*,
        round((m.pct_invalid - f.median_pct_invalid)::numeric, 1) AS pct_invalid_vs_fleet,
        round((m.dropouts_per_day - f.median_dropouts_per_day)::numeric, 2)
            AS dropouts_per_day_vs_fleet,
        round((m.pct_drift - f.median_pct_drift)::numeric, 1)     AS pct_drift_vs_fleet,
        -- NULLS LAST: Postgres sorts NULLs first under DESC, which would rank missing data as worst
        rank() OVER (ORDER BY m.pct_invalid DESC NULLS LAST)      AS rank_invalid,
        rank() OVER (ORDER BY m.dropouts_per_day DESC NULLS LAST) AS rank_dropouts,
        rank() OVER (ORDER BY m.pct_drift DESC NULLS LAST)        AS rank_drift
    FROM metrics AS m
    CROSS JOIN fleet AS f
)

SELECT
    moteid,
    n_readings,
    n_active_days,
    pct_invalid,
    pct_invalid_vs_fleet,
    rank_invalid,
    n_dropouts,
    dropouts_per_day,
    dropouts_per_day_vs_fleet,
    rank_dropouts,
    pct_drift,
    pct_drift_vs_fleet,
    rank_drift,
    rank() OVER (ORDER BY rank_invalid + rank_dropouts + rank_drift) AS overall_rank
FROM ranked
ORDER BY overall_rank
