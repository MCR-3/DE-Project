-- Q5. Which regions have the highest density of "Awaiting Inspection" food venues surrounding
-- "Requires Improvement" schools? Density = awaiting venues within 1 mile (haversine distance, no
-- extension needed) per school.
-- A table, not a view: the distance join compares every such school with every awaiting venue.
{{ config(materialized='table') }}

SELECT
    s.region,
    COUNT(DISTINCT s.urn) AS schools,
    COUNT(DISTINCT v.fhrs_id) AS awaiting_venues_nearby,
    ROUND(COUNT(DISTINCT v.fhrs_id) / COUNT(DISTINCT s.urn), 2) AS awaiting_per_school

FROM {{ ref('v_school_latest') }} s

LEFT JOIN {{ ref('v_venue_latest') }} v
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
    -- Data-gap conditions:
    -- * a school without coordinates can never have a venue within 1 mile; counting it would add
    --   schools with 0 venues and lower the density for lack of data;
    AND s.latitude IS NOT NULL
    AND s.longitude IS NOT NULL
    -- * only schools of authorities with FSA venues in the warehouse, for the same reason (no FSA data
    --   for the authority means 0 venues, not a low density);
    AND EXISTS (
        SELECT 1
        FROM {{ ref('v_venue_latest') }} coverage
        WHERE coverage.la_code = s.la_code
    )
    -- * a school without a region cannot be placed in a region.
    AND s.region IS NOT NULL

GROUP BY s.region
ORDER BY awaiting_per_school DESC
