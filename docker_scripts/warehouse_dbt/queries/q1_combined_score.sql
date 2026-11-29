WITH schools AS (
    SELECT
        la_code,
        AVG(score) AS school_score
    FROM gold.v_school_latest
    GROUP BY la_code
),

venues AS (
    SELECT
        la_code,
        AVG(score) AS hygiene_score
    FROM gold.v_venue_latest
    WHERE rating IS NOT NULL
    GROUP BY la_code
),

authorities AS (
    SELECT DISTINCT
        local_authority_code,
        local_authority_name
    FROM gold.dim_geography
)

SELECT
    a.local_authority_name,
    ROUND(s.school_score, 1) AS school_score,
    ROUND(v.hygiene_score, 1) AS hygiene_score,
    ROUND(
        (s.school_score + v.hygiene_score) / 2, 1
    ) AS combined_score

FROM schools s
JOIN venues v
    ON s.la_code = v.la_code
JOIN authorities a
    ON s.la_code = a.local_authority_code

ORDER BY combined_score DESC, a.local_authority_name
LIMIT 5