{{ config(materialized='view') }}

WITH completed_runs AS (

    SELECT source, run_id
    FROM {{ source('staging', 'stg_load_log') }}
    WHERE (NOT sample OR {{ var('include_sample', false) }})

),

-- The run that defines the current state of each source (a row last seen in an older run is Closed).
-- docs/staging/warehouse-contract.md, "Which runs to read": the latest FULL run, highest run_id. A sample
-- run covers a few authorities only, so it must never be the latest run: if it were, every row outside
-- its authorities would be marked Closed. Only with include_sample, and only for a source that has no
-- full run at all, the sample run staged last stands in (test warehouses; sample run ids such as
-- gy_test are not dates, hence loaded_at rather than run_id).
full_latest AS (

    SELECT source, MAX(run_id) AS run_id
    FROM {{ source('staging', 'stg_load_log') }}
    WHERE NOT sample
    GROUP BY source

),

latest_runs AS (

    SELECT source, run_id
    FROM full_latest

    UNION ALL

    SELECT source, arg_max(run_id, loaded_at) AS run_id
    FROM {{ source('staging', 'stg_load_log') }}
    WHERE sample
        AND {{ var('include_sample', false) }}
        AND source NOT IN (SELECT source FROM full_latest)
    GROUP BY source

),

schools AS (

    SELECT
        CAST(s.urn AS VARCHAR) AS source_id,
        s.school_name AS name,
        'School' AS type,
        s.type_of_education AS business_type,
        s.postcode,
        s.postcode_sector,
        s.la_code AS local_authority,
        CAST(s.latitude AS DOUBLE) AS latitude,
        CAST(s.longitude AS DOUBLE) AS longitude,
        s.last_seen_date,
        CASE
            WHEN s.last_seen_run_id = r.run_id
            THEN 'Active'
            ELSE 'Closed'
        END AS status
    FROM {{ source('staging', 'stg_school') }} s
    JOIN latest_runs r
        ON r.source = 'ofsted'
    JOIN completed_runs c
        ON c.source = 'ofsted'
        AND c.run_id = s.run_id
    JOIN completed_runs seen
        ON seen.source = 'ofsted'
        AND seen.run_id = s.last_seen_run_id

),

food_establishments AS (

    SELECT
        CAST(f.fhrs_id AS VARCHAR) AS source_id,
        f.business_name AS name,
        'Food venue' AS type,
        b.business_type_name AS business_type,
        f.postcode,
        f.postcode_sector,
        f.la_code AS local_authority,
        CAST(f.latitude AS DOUBLE) AS latitude,
        CAST(f.longitude AS DOUBLE) AS longitude,
        f.last_seen_date,
        CASE
            WHEN f.last_seen_run_id = r.run_id
            THEN 'Active'
            ELSE 'Closed'
        END AS status
    FROM {{ source('staging', 'stg_food_establishment') }} f
    JOIN latest_runs r
        ON r.source = 'fsa'
    JOIN completed_runs c
        ON c.source = 'fsa'
        AND c.run_id = f.run_id
    JOIN completed_runs seen
        ON seen.source = 'fsa'
        AND seen.run_id = f.last_seen_run_id
    LEFT JOIN {{ source('staging', 'stg_business_type') }} b
        ON f.business_type_id = b.business_type_id

)

SELECT * FROM schools

UNION ALL

SELECT * FROM food_establishments