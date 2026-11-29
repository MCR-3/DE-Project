SELECT
    inspection_id,
    measure_id,
    COUNT(*) AS row_count
FROM {{ ref('fact_inspection_measure') }}
GROUP BY inspection_id, measure_id
HAVING COUNT(*) > 1