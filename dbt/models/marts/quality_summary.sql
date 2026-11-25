/*
View the count and reasons for the invali flags at the current setting
*/
SELECT
    coalesce(invalid_reason, 'valid')                  AS reason,
    count(*)                                           AS n_readings,
    round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS pct_of_total
FROM {{ ref('stg_readings') }}
GROUP BY reason
ORDER BY n_readings DESC
