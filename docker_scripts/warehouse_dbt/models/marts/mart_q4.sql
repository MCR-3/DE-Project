-- Q4. Which Local Authorities have the longest average time since the most recent inspection, for both
-- schools and food establishments? Inspection age is counted in days up to the analysis reference date:
-- the latest fetch date of the FSA data in the warehouse (the date the newest run received it; the
-- fetch date replaced the API's ExtractDate). Schools use their latest inspection of any type (graded
-- or not). Only venues with a 0-5 rating and a real inspection date are used: the others (awaiting
-- inspection, exempt) are dated by their first fetch, and the FSA writes 1900-01-01 when it has no date
-- (awaiting publication, and some rated venues). Local Authorities are compared with the median across all
-- Local Authorities.
WITH reference_date AS (
    SELECT MAX(last_fetch_date) AS ref_date
    FROM {{ ref('fact_inspection_measure') }}
),

school_last_inspection AS (
    SELECT
        i.source_id AS urn,
        MAX(d.date) AS last_inspection_date
    FROM {{ ref('fact_inspection_measure') }} f
    JOIN {{ ref('dim_institution') }} i
        ON f.institution_id = i.institution_id
    JOIN {{ ref('dim_date') }} d
        ON f.date_id = d.date_id
    WHERE i.type = 'School'
    GROUP BY i.source_id
),

authorities AS (
    SELECT DISTINCT
        local_authority_code,
        local_authority_name
    FROM {{ ref('dim_geography') }}
),

schools AS (
    SELECT
        c.local_authority AS la_code,
        AVG(date_diff('day', s.last_inspection_date, r.ref_date)) AS school_age
    FROM school_last_inspection s
    JOIN {{ ref('dim_institution') }} c
        ON c.source_id = s.urn
        AND c.type = 'School'
        AND c.is_current = TRUE
    CROSS JOIN reference_date r
    GROUP BY c.local_authority
),

venues AS (
    SELECT
        v.la_code,
        AVG(date_diff('day', v.rating_date, r.ref_date)) AS food_age
    FROM {{ ref('v_venue_latest') }} v
    CROSS JOIN reference_date r
    WHERE v.rating IS NOT NULL
        AND v.rating_date > DATE '1900-01-01'
    GROUP BY v.la_code
),

la AS (
    SELECT
        s.la_code AS local_authority_code,
        a.local_authority_name,
        s.school_age,
        v.food_age,
        MEDIAN(s.school_age) OVER () AS med_school,
        MEDIAN(v.food_age) OVER () AS med_food
    FROM schools s
    JOIN venues v
        ON s.la_code = v.la_code
    JOIN authorities a
        ON s.la_code = a.local_authority_code
)

SELECT
    local_authority_code,
    local_authority_name,
    ROUND(school_age) AS avg_school_inspection_age_days,
    ROUND(food_age) AS avg_food_inspection_age_days,
    CASE
        WHEN school_age > med_school AND food_age > med_food THEN 'Both above median'
        WHEN school_age > med_school THEN 'Schools only'
        WHEN food_age > med_food THEN 'Food only'
        ELSE 'Both at or below median'
    END AS inspection_gap

FROM la

-- high only if both are long
ORDER BY LEAST(school_age / NULLIF(med_school, 0), food_age / NULLIF(med_food, 0)) DESC,
    local_authority_name
