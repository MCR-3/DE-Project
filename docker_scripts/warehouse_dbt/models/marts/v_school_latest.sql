{{ config(materialized='view') }}

SELECT
    s.urn,
    i.local_authority AS la_code,
    g.local_authority_name,
    g.region,
    i.postcode,
    g.postcode_sector,
    i.latitude,
    i.longitude,
    s.inspection_date,
    s.score,
    s.band

FROM {{ ref('v_school_inspection') }} s

JOIN {{ ref('dim_institution') }} i
    ON s.urn = i.source_id
    AND i.type = 'School'
    AND i.is_current = TRUE

LEFT JOIN {{ ref('dim_geography') }} g
    ON i.local_authority = g.local_authority_code
    AND g.postcode_sector IS NOT DISTINCT FROM
        LEFT(i.postcode, LENGTH(i.postcode) - 2)

QUALIFY ROW_NUMBER() OVER (
    PARTITION BY s.urn
    ORDER BY s.inspection_date DESC, s.inspection_id DESC
) = 1