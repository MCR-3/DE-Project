{{ config(materialized='view') }}

-- Composite score and band of each school at each graded inspection (report section 7). Both use the
-- composite measures only (in_composite: the four key judgements of EIF 2019, the six core areas of the
-- renewed framework); the overall grade, the "where applicable" areas and ungraded outcomes are left out.
-- band = worst composite grade: Inadequate is the scale's worst grade (4 or 5), Requires improvement the
-- next one (3 or 4).
SELECT
    i.source_id AS urn,
    f.inspection_id,
    d.date AS inspection_date,

    AVG(f.normalised_score) AS score,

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
    AND m.in_composite = TRUE
    AND f.normalised_score IS NOT NULL

GROUP BY
    i.source_id,
    f.inspection_id,
    d.date