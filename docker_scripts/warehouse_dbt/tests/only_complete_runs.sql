-- Fails when staging is not the state of a complete run. Staging keeps one row per school / business, so a
-- run that is partial, not finalized, or of unknown completeness takes rows over from the latest complete
-- run, and int_* (which skips such runs) would silently miss them. A source without any complete run fails
-- too: its tables would be built empty. Each row returned is a run to stage again with
-- STAGING_SAMPLE_PERCENT=100 (then run warehouse_load again), or build a test warehouse (include_sample).
-- Older runs (for Ofsted: of an older release, then a lower run_id) and finalized sample runs are not reported.
-- It runs right after int_institution, so a failure stops the snapshot and the tables that depend on it.
-- depends_on: {{ ref('int_institution') }}
{% if var('include_sample', false) %}

SELECT 1 AS not_checked WHERE FALSE

{% else %}

WITH latest AS (

    SELECT source, run_id, COALESCE(published_date, DATE '1900-01-01') AS release_date
    FROM {{ source('staging', 'stg_load_log') }}
    WHERE NOT sample AND complete
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY source
        ORDER BY published_date DESC NULLS LAST, run_id DESC
    ) = 1

),

last_seen AS (

    SELECT 'ofsted' AS source, last_seen_run_id AS run_id, COUNT(*) AS row_count,
        COALESCE(MAX(last_seen_published_date), DATE '1900-01-01') AS release_date
    FROM {{ source('staging', 'stg_school') }}
    GROUP BY last_seen_run_id

    UNION ALL

    SELECT 'fsa' AS source, last_seen_run_id AS run_id, COUNT(*) AS row_count,
        DATE '1900-01-01' AS release_date
    FROM {{ source('staging', 'stg_food_establishment') }}
    GROUP BY last_seen_run_id

)

SELECT s.source, s.run_id, s.row_count, l.run_id AS latest_complete_run
FROM last_seen s
LEFT JOIN latest l
    ON l.source = s.source
LEFT JOIN {{ source('staging', 'stg_load_log') }} g
    ON g.source = s.source
    AND g.run_id = s.run_id
WHERE NOT COALESCE(g.sample OR g.complete, FALSE)
    AND (l.run_id IS NULL
        OR s.release_date > l.release_date
        OR (s.release_date = l.release_date AND s.run_id > l.run_id))

{% endif %}
