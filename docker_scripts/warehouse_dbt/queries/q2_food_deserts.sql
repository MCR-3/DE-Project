-- Q2. Are there "educational food deserts": Local Authorities that have highly-rated schools but zero
-- food venues rated 4 or 5? Highly rated = school score of at least 75 out of 100 (working threshold).
WITH authorities AS (
    SELECT DISTINCT
        local_authority_code,
        local_authority_name
    FROM gold.dim_geography
)

SELECT
    a.local_authority_name,
    COUNT(*) AS highly_rated_schools

FROM gold.v_school_latest s

JOIN authorities a
    ON s.la_code = a.local_authority_code

WHERE s.score >= 75
    AND NOT EXISTS (
        SELECT 1
        FROM gold.v_venue_latest v
        WHERE v.la_code = s.la_code
            AND v.rating >= 4
    )

GROUP BY s.la_code, a.local_authority_name

ORDER BY highly_rated_schools DESC, a.local_authority_name
