SELECT
    coalesce(invalid_reason, 'valid')                       as reason,
    count(*)                                                as n_readings,
    round(100.0 * count(*) / sum(count(*)) over (), 2)      as pct_of_total
FROM {{ ref('stg_readings') }}
GROUP BY 1
ORDER BY 2 desc
