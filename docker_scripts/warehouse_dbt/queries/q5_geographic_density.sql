SELECT
    s.region,
    COUNT(DISTINCT s.urn) AS schools,
    COUNT(DISTINCT v.fhrs_id) AS awaiting_venues_nearby,

    ROUND(
        COUNT(DISTINCT v.fhrs_id) * 1.0
        / COUNT(DISTINCT s.urn),
        2
    ) AS awaiting_per_school

FROM gold.v_school_latest s

LEFT JOIN gold.v_venue_latest v
    ON v.status = 'AwaitingInspection'

    AND v.latitude BETWEEN
        s.latitude - 0.0146 AND s.latitude + 0.0146

    AND 2 * 3958.8 * ASIN(SQRT(
        POWER(SIN(RADIANS(v.latitude - s.latitude) / 2), 2)
        + COS(RADIANS(s.latitude))
        * COS(RADIANS(v.latitude))
        * POWER(SIN(RADIANS(v.longitude - s.longitude) / 2), 2)
    )) <= 1

WHERE s.band = 'Requires improvement'
    AND s.latitude IS NOT NULL
    AND s.longitude IS NOT NULL
        AND EXISTS (
        SELECT 1
        FROM gold.v_venue_latest coverage
        WHERE coverage.la_code = s.la_code
    )

GROUP BY s.region
ORDER BY awaiting_per_school DESC