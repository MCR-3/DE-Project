-- Q3. What percentage of failing food venues (rating 0 to 2) are located in the exact same postcode as
-- an "Inadequate" rated school? Postcodes are normalised (upper case, one space) by staging.
SELECT
    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE EXISTS (
                SELECT 1
                FROM gold.v_school_latest s
                WHERE s.postcode = v.postcode
                    AND s.band = 'Inadequate'
            )
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS pct_failing_venues_with_inadequate_school

FROM gold.v_venue_latest v

WHERE v.rating <= 2
