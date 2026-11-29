WITH evolution AS (
    SELECT
        s.urn,
        l.postcode_sector,
        s.inspection_date AS d,
        s.score,
        LAG(s.score) OVER (
            PARTITION BY s.urn
            ORDER BY s.inspection_date, s.inspection_id
        ) AS previous_score

    FROM gold.v_school_inspection s
    JOIN gold.v_school_latest l
        ON s.urn = l.urn
),

venue_rating AS (
    SELECT
        g.postcode_sector,
        d.date AS rating_date,
        f.raw_score AS rating

    FROM gold.fact_inspection_measure f
    JOIN gold.dim_geography g
        ON f.geo_id = g.geo_id
    JOIN gold.dim_date d
        ON f.date_id = d.date_id
    JOIN gold.dim_measure m
        ON f.measure_id = m.measure_id

    WHERE m.measure_code = 'FHRS_OVERALL'
        AND f.raw_score IS NOT NULL
),

changes AS (
    SELECT
        e.*,
        CASE
            WHEN score > previous_score THEN 'upgrade'
            WHEN score < previous_score THEN 'downgrade'
            ELSE 'unchanged'
        END AS direction

    FROM evolution e
    WHERE previous_score IS NOT NULL
)

SELECT
    e.direction,
    COUNT(*) AS school_inspections,
    ROUND(
        AVG(h.after_avg - h.before_avg), 2
    ) AS avg_change_in_hygiene_rating

FROM changes e

CROSS JOIN LATERAL (
    SELECT
        AVG(v.rating) FILTER (
            WHERE v.rating_date >= e.d - INTERVAL '12 months'
                AND v.rating_date < e.d
        ) AS before_avg,

        AVG(v.rating) FILTER (
            WHERE v.rating_date >= e.d
                AND v.rating_date < e.d + INTERVAL '12 months'
        ) AS after_avg

    FROM venue_rating v
    WHERE v.postcode_sector = e.postcode_sector
) h

WHERE h.before_avg IS NOT NULL
    AND h.after_avg IS NOT NULL

GROUP BY e.direction
ORDER BY avg_change_in_hygiene_rating DESC