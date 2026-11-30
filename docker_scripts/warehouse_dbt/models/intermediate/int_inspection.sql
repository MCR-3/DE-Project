{{ config(materialized='view') }}

WITH completed_runs AS (

    SELECT source, run_id
    FROM {{ source('staging', 'stg_load_log') }}
    WHERE ((NOT sample AND complete) OR {{ var('include_sample', false) }})

),

fsa AS (

    SELECT
        'FSA:' || CAST(f.fsa_inspection_id AS VARCHAR)
            AS inspection_id,
        CAST(f.fhrs_id AS VARCHAR) AS source_id,
        'Food venue' AS type,
        COALESCE(f.rating_date, f.first_fetch_date)
            AS inspection_date,
        f.last_seen_run_id,
        f.last_fetch_date,
        m.measure_code,
        m.level_text,
        m.raw_score
    FROM {{ source('staging', 'stg_fsa_inspection') }} f
    JOIN {{ source('staging', 'stg_inspection_measure') }} m
        ON f.fsa_inspection_id = m.fsa_inspection_id
    JOIN completed_runs r
        ON r.source = 'fsa'
        AND r.run_id = f.run_id
    JOIN completed_runs mr
        ON mr.source = 'fsa'
        AND mr.run_id = m.run_id

),

ofsted AS (

    SELECT
        'OFSTED:' || CAST(o.inspection_number AS VARCHAR)
            AS inspection_id,
        CAST(o.urn AS VARCHAR) AS source_id,
        'School' AS type,
        o.inspection_start_date AS inspection_date,
        CAST(NULL AS VARCHAR) AS last_seen_run_id,
        CAST(NULL AS DATE) AS last_fetch_date,
        m.measure_code,
        m.level_text,
        m.raw_score
    FROM {{ source('staging', 'stg_ofsted_inspection') }} o
    JOIN {{ source('staging', 'stg_inspection_measure') }} m
        ON o.inspection_number = m.ofsted_inspection_number
    JOIN completed_runs r
        ON r.source = 'ofsted'
        AND r.run_id = o.run_id
    JOIN completed_runs mr
        ON mr.source = 'ofsted'
        AND mr.run_id = m.run_id

)

SELECT * FROM fsa

UNION ALL

SELECT * FROM ofsted