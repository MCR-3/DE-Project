WITH locations AS (
    SELECT
        postcode_sector,
        local_authority AS la_code
    FROM {{ ref('dim_institution') }}
    GROUP BY postcode_sector, local_authority
),

geography AS (
    SELECT
        l.postcode_sector,
        l.la_code AS local_authority_code,
        a.la_name AS local_authority_name,
        a.region

    FROM locations l

    LEFT JOIN {{ source('staging', 'stg_local_authority') }} a
        ON l.la_code = a.la_code

    WHERE a.country = 'England'
        OR l.la_code IS NULL
)

SELECT
    CAST(ROW_NUMBER() OVER (
        ORDER BY local_authority_code, postcode_sector
    ) AS INTEGER) AS geo_id,
    postcode_sector,
    local_authority_code,
    local_authority_name,
    region

FROM geography