SELECT *
FROM {{ ref('fact_inspection_measure') }}
WHERE normalised_score < 0
   OR normalised_score > 100
   OR (raw_score IS NOT NULL AND normalised_score IS NULL)