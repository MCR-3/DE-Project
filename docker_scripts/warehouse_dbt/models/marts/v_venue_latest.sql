{{ config(materialized='view') }}

SELECT
    i.source_id AS fhrs_id,
    i.local_authority AS la_code,
    g.local_authority_name,
    i.postcode_sector,
    i.postcode,
    i.latitude,
    i.longitude,
    d.date AS rating_date,
    f.raw_score AS rating,
    f.normalised_score AS score,
    l.level_text AS status

FROM {{ ref('fact_inspection_measure') }} f

JOIN {{ ref('dim_institution') }} h
    ON f.institution_id = h.institution_id

JOIN {{ ref('dim_institution') }} i
    ON h.source_id = i.source_id
    AND h.type = i.type
    AND i.is_current = TRUE

JOIN {{ ref('dim_measure') }} m
    ON f.measure_id = m.measure_id

JOIN {{ ref('dim_level') }} l
    ON f.level_id = l.level_id

JOIN {{ ref('dim_date') }} d
    ON f.date_id = d.date_id

LEFT JOIN {{ ref('dim_geography') }} g
    ON i.local_authority IS NOT DISTINCT FROM g.local_authority_code
    AND i.postcode_sector IS NOT DISTINCT FROM g.postcode_sector

WHERE i.type = 'Food venue'
    AND m.measure_code = 'FHRS_OVERALL'

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY i.source_id
    ORDER BY
        f.last_seen_run_id DESC NULLS LAST,
        f.last_fetch_date DESC NULLS LAST,
        d.date DESC,
        f.inspection_id DESC
) = 1