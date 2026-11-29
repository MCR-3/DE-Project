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
    AND regexp_full_match(
        v.postcode,
        '[A-Z]{1,2}[0-9][A-Z0-9]? [0-9][A-Z]{2}'
    )