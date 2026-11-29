-- Q1. Which top 5 Local Authorities have the highest combined average score for both school ratings
-- and food hygiene? Venues without a numeric rating (awaiting inspection, exempt) are left out of the
-- hygiene average. hygiene_violation_rate is the Hygiene Violation Rate KPI (share of venues rated 0-2).
-- Every authority with both scores is kept, ranked: the top 5 is `WHERE rank <= 5`.
WITH schools AS (
    SELECT
        la_code,
        AVG(score) AS school_score
    FROM {{ ref('v_school_latest') }}
    GROUP BY la_code
),

venues AS (
    SELECT
        la_code,
        AVG(rating * 20.0) AS hygiene_score,
        100.0 * AVG(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) AS violation_rate
    FROM {{ ref('v_venue_latest') }}
    WHERE rating IS NOT NULL
    GROUP BY la_code
),

authorities AS (
    SELECT DISTINCT
        local_authority_code,
        local_authority_name
    FROM {{ ref('dim_geography') }}
),

scores AS (
    SELECT
        s.la_code AS local_authority_code,
        a.local_authority_name,
        ROUND(s.school_score, 1) AS school_score,
        ROUND(v.hygiene_score, 1) AS hygiene_score,
        ROUND((s.school_score + v.hygiene_score) / 2, 1) AS combined_score,
        ROUND(v.violation_rate, 1) AS hygiene_violation_rate
    FROM schools s
    JOIN venues v
        ON s.la_code = v.la_code
    JOIN authorities a
        ON s.la_code = a.local_authority_code
)

SELECT
    CAST(RANK() OVER (ORDER BY combined_score DESC) AS INTEGER) AS rank,
    *
FROM scores
ORDER BY rank, local_authority_name
