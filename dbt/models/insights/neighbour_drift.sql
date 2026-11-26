/*
Compares each mote to the IQR of all motes at the same hour to find
which motes drift from their neighbours, and who drifts first?
 */
WITH
hourly_fleet AS (
    SELECT
        date_trunc('hour', reading_ts)                            AS reading_hour,
        count(DISTINCT moteid)                                    AS n_motes,
        percentile_cont(0.25) WITHIN GROUP (ORDER BY temperature) AS q1_temp,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY temperature) AS q3_temp,
        percentile_cont(0.25) WITHIN GROUP (ORDER BY humidity)    AS q1_humidity,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY humidity)    AS q3_humidity,
        percentile_cont(0.25) WITHIN GROUP (ORDER BY light)       AS q1_light,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY light)       AS q3_light,
        percentile_cont(0.25) WITHIN GROUP (ORDER BY voltage)     AS q1_voltage,
        percentile_cont(0.75) WITHIN GROUP (ORDER BY voltage)     AS q3_voltage
    FROM {{ ref('stg_readings') }}
    WHERE is_valid  -- baseline from healthy readings so dying motes don't skew it
    GROUP BY reading_hour
),

flagged AS (
    SELECT
        r.moteid,
        r.reading_ts,
        r.temperature NOT BETWEEN f.q1_temp - {{ var('iqr_k', 1.5) }} * (f.q3_temp - f.q1_temp)
        AND f.q3_temp + {{ var('iqr_k', 1.5) }} * (f.q3_temp - f.q1_temp)
            AS temp_outlier,
        r.humidity NOT BETWEEN f.q1_humidity
        - {{ var('iqr_k', 1.5) }} * (f.q3_humidity - f.q1_humidity)
        AND f.q3_humidity + {{ var('iqr_k', 1.5) }} * (f.q3_humidity - f.q1_humidity)
            AS humidity_outlier,
        r.light NOT BETWEEN f.q1_light - {{ var('iqr_k', 1.5) }} * (f.q3_light - f.q1_light)
        AND f.q3_light + {{ var('iqr_k', 1.5) }} * (f.q3_light - f.q1_light)
            AS light_outlier,
        r.voltage NOT BETWEEN f.q1_voltage - {{ var('iqr_k', 1.5) }} * (f.q3_voltage - f.q1_voltage)
        AND f.q3_voltage + {{ var('iqr_k', 1.5) }} * (f.q3_voltage - f.q1_voltage)
            AS voltage_outlier
    FROM {{ ref('stg_readings') }} AS r
    INNER JOIN hourly_fleet AS f
        ON date_trunc('hour', r.reading_ts) = f.reading_hour
    WHERE f.n_motes >= 5  -- too few motes in an hour gives a meaningless IQR
)

SELECT
    moteid,
    count(*)                                     AS n_readings,
    round(100.0 * avg(temp_outlier::int), 1)     AS pct_temp_outlier,
    round(100.0 * avg(humidity_outlier::int), 1) AS pct_humidity_outlier,
    round(100.0 * avg(light_outlier::int), 1)    AS pct_light_outlier,
    round(100.0 * avg(voltage_outlier::int), 1)  AS pct_voltage_outlier,
    min(
        reading_ts) FILTER (
        WHERE temp_outlier OR humidity_outlier
        OR light_outlier OR voltage_outlier
    )                                            AS first_outlier_ts
FROM flagged
GROUP BY moteid
ORDER BY first_outlier_ts NULLS LAST
