WITH inspections AS (

    SELECT *
    FROM {{ ref('int_inspection') }}

),

matched_institutions AS (

    SELECT
        i.*,
        d.institution_id,
        d.postcode_sector,
        d.local_authority
    FROM inspections i
    LEFT JOIN {{ ref('dim_institution') }} d
        ON i.source_id = d.source_id
        AND i.type = d.type

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY i.inspection_id, i.measure_code
        ORDER BY
            CASE
                WHEN i.inspection_date >= d.valid_from
                 AND (
                     i.inspection_date < d.valid_to
                     OR d.valid_to IS NULL
                 )
                THEN 0
                ELSE 1
            END,
            d.valid_from ASC
    ) = 1

)

SELECT
    i.inspection_id,
    i.institution_id,
    m.measure_id,
    l.level_id,
    d.date_id,
    g.geo_id,

    CAST(i.raw_score AS DOUBLE) AS raw_score,

    CASE
        WHEN i.raw_score IS NULL THEN NULL

        WHEN LOWER(m.better_when) = 'higher' THEN
            100.0 * (i.raw_score - m.min_value)
            / NULLIF(m.max_value - m.min_value, 0)

        WHEN LOWER(m.better_when) = 'lower' THEN
            100.0 * (m.max_value - i.raw_score)
            / NULLIF(m.max_value - m.min_value, 0)

    END AS normalised_score,

    i.last_seen_run_id,
    i.last_fetch_date

FROM matched_institutions i

LEFT JOIN {{ ref('dim_measure') }} m
    ON i.measure_code = m.measure_code

LEFT JOIN {{ ref('dim_level') }} l
    ON m.scale = l.scale
    AND i.level_text = l.level_text

LEFT JOIN {{ ref('dim_date') }} d
    ON i.inspection_date = d.date

LEFT JOIN {{ ref('dim_geography') }} g
    ON i.local_authority IS NOT DISTINCT FROM g.local_authority_code
    AND i.postcode_sector IS NOT DISTINCT FROM g.postcode_sector