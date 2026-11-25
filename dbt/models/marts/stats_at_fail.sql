WITH failed AS (
    SELECT moteid, min(reading_ts) filter (WHERE NOT is_valid) AS fail_ts
    FROM {{ ref('stg_readings') }}
    GROUP BY moteid
)

SELECT
    f.moteid,
    f.fail_ts,
    r.temperature,
    r.humidity,
    r.light,
    r.voltage,
    r.invalid_reason
FROM failed f
    LEFT JOIN {{ ref('stg_readings') }} r
        ON r.moteid = f.moteid AND r.reading_ts = f.fail_ts
