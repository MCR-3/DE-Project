SELECT
    dbt_scd_id AS institution_id,
    source_id,
    name,
    type,
    business_type,
    postcode,
    postcode_sector,
    local_authority,
    latitude,
    longitude,
    status,
    CAST(dbt_valid_from AS DATE) AS valid_from,
    CAST(dbt_valid_to AS DATE) AS valid_to,
    dbt_valid_to IS NULL AND status = 'Active' AS is_current
FROM {{ ref('institution_snapshot') }}