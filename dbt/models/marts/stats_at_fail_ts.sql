/*
View the status of the mote at the first invalid flag by TIMESTAMP
*/
WITH failed AS (
    SELECT
        moteid,
        min(reading_ts) FILTER (WHERE NOT is_valid) AS fail_ts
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
FROM failed AS f
LEFT JOIN {{ ref('stg_readings') }} AS r
    ON f.moteid = r.moteid AND f.fail_ts = r.reading_ts
