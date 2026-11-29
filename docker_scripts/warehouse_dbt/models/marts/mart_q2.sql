-- Q2. Are there "educational food deserts": Local Authorities that have highly-rated schools but zero
-- food venues rated 4 or 5? Highly rated = school score of at least 75 out of 100 (working threshold).
WITH authorities AS (
    SELECT DISTINCT
        local_authority_code,
        local_authority_name
    FROM {{ ref('dim_geography') }}
)

SELECT
    s.la_code AS local_authority_code,
    a.local_authority_name,
    COUNT(*) AS highly_rated_schools

FROM {{ ref('v_school_latest') }} s

JOIN authorities a
    ON s.la_code = a.local_authority_code

WHERE s.score >= 75

    -- Data-gap condition: only authorities with at least one FSA venue in the warehouse. Without it, an
    -- authority with no FSA data at all (a sample run, or an authority missing from a run) has "zero
    -- venues rated 4 or 5" and is wrongly reported as a food desert.
    AND EXISTS (
        SELECT 1
        FROM {{ ref('v_venue_latest') }} v
        WHERE v.la_code = s.la_code
    )

    AND NOT EXISTS (
        SELECT 1
        FROM {{ ref('v_venue_latest') }} v
        WHERE v.la_code = s.la_code
            AND v.rating >= 4
    )

GROUP BY s.la_code, a.local_authority_name

ORDER BY highly_rated_schools DESC, a.local_authority_name
