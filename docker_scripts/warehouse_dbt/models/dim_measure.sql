SELECT
    CAST(ROW_NUMBER() OVER (ORDER BY measure_code) AS INTEGER) AS measure_id,
    measure_code,
    measure_name,
    source,
    min_value,
    max_value,
    better_when,
    is_overall,
    scale,
    in_composite
FROM {{ source('staging', 'stg_measure') }}