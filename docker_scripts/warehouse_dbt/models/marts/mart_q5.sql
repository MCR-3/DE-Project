-- Q5. Which regions have the highest density of "Awaiting Inspection" food venues surrounding
-- "Requires Improvement" schools? Density = awaiting venues within 1 mile (haversine distance, no
-- extension needed) per school.
SELECT
    s.region,
    COUNT(DISTINCT s.urn) AS schools,
    COUNT(DISTINCT v.fhrs_id) AS awaiting_venues_nearby,
    ROUND(COUNT(DISTINCT v.fhrs_id) / COUNT(DISTINCT s.urn), 2) AS awaiting_per_school

FROM gold.v_school_latest s

LEFT JOIN gold.v_venue_latest v
    ON v.status = 'AwaitingInspection'
    -- pre-filter (about 1 mile of latitude)
    AND v.latitude BETWEEN s.latitude - 0.0146 AND s.latitude + 0.0146
    -- haversine, in miles
    AND 2 * 3958.8 * ASIN(SQRT(
        POWER(SIN(RADIANS(v.latitude - s.latitude) / 2), 2)
        + COS(RADIANS(s.latitude))
        * COS(RADIANS(v.latitude))
        * POWER(SIN(RADIANS(v.longitude - s.longitude) / 2), 2)
    )) <= 1

WHERE s.band = 'Requires improvement'

GROUP BY s.region
ORDER BY awaiting_per_school DESC
