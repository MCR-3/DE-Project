{{ config(materialized='view') }}

SELECT
    i.source_id AS urn,
    f.inspection_id,
    d.date AS inspection_date,

    AVG(f.normalised_score) FILTER (
        WHERE m.in_composite = TRUE
    ) AS score,

    CASE
        WHEN BOOL_OR(f.raw_score = m.max_value)
            THEN 'Inadequate'

        WHEN BOOL_OR(f.raw_score = m.max_value - 1)
            THEN 'Requires improvement'

        ELSE 'Good or better'
    END AS band

FROM {{ ref('fact_inspection_measure') }} f

JOIN {{ ref('dim_institution') }} i
    ON f.institution_id = i.institution_id

JOIN {{ ref('dim_measure') }} m
    ON f.measure_id = m.measure_id

JOIN {{ ref('dim_date') }} d
    ON f.date_id = d.date_id

WHERE i.type = 'School'
    AND m.scale IN ('OFSTED_4_POINT', 'OFSTED_5_POINT')
    AND f.normalised_score IS NOT NULL

GROUP BY
    i.source_id,
    f.inspection_id,
    d.date

HAVING COUNT(*) FILTER (
    WHERE m.in_composite = TRUE
) > 0