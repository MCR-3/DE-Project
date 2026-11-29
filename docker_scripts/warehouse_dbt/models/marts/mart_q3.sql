-- Q3. What percentage of failing food venues (rating 0 to 2) are located in the exact same postcode as
-- an "Inadequate" rated school? Postcodes are normalised (upper case, one space) by staging.
-- One row.
WITH failing AS (
    SELECT
        v.fhrs_id,
        EXISTS (
            SELECT 1
            FROM {{ ref('v_school_latest') }} s
            WHERE s.postcode = v.postcode
                AND s.band = 'Inadequate'
        ) AS near_inadequate_school
    FROM {{ ref('v_venue_latest') }} v
    WHERE v.rating <= 2
        -- Data-gap condition: only venues with a full postcode. A venue with no postcode or a partial
        -- one (staging keeps them, `postcode_is_partial`) can never equal a school's postcode, so
        -- counting it would lower the percentage for lack of data, not because it is far from schools.
        AND regexp_full_match(v.postcode, '[A-Z]{1,2}[0-9][A-Z0-9]? [0-9][A-Z]{2}')
)

SELECT
    COUNT(*) AS failing_venues,
    COUNT(*) FILTER (WHERE near_inadequate_school) AS failing_venues_with_inadequate_school,
    ROUND(100.0 * COUNT(*) FILTER (WHERE near_inadequate_school) / NULLIF(COUNT(*), 0), 2)
        AS pct_failing_venues_with_inadequate_school
FROM failing
