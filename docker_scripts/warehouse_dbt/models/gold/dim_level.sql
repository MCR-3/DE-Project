WITH levels AS (

    -- Ofsted assessment levels
    SELECT
        scale,
        level_value,
        level_text,
        is_rated
    FROM {{ source('staging', 'stg_ofsted_level') }}

    UNION ALL

    -- FSA overall ratings
    SELECT DISTINCT
        'FHRS_0_5' AS scale,
        CASE
            WHEN rating_key_name IN ('0', '1', '2', '3', '4', '5')
            THEN CAST(rating_key_name AS INTEGER)
            ELSE NULL
        END AS level_value,
        rating_key_name AS level_text,
        rating_key_name IN ('0', '1', '2', '3', '4', '5') AS is_rated
    FROM {{ source('staging', 'stg_fsa_rating') }}
    WHERE rating_key_name IS NOT NULL

    UNION ALL

    -- FSA penalty points
    SELECT DISTINCT
        'FHRS_POINTS' AS scale,
        score AS level_value,
        CAST(score AS VARCHAR) AS level_text,
        TRUE AS is_rated
    FROM {{ source('staging', 'stg_fsa_score_descriptor') }}

)

SELECT
    CAST(ROW_NUMBER() OVER (
        ORDER BY scale, level_text
    ) AS INTEGER) AS level_id,
    scale,
    level_value,
    level_text,
    is_rated
FROM levels