{% snapshot institution_snapshot %}

{{
    config(
        target_schema='snapshots',
        unique_key="type || ':' || source_id",
        strategy='check',
        check_cols=[
            'name',
            'business_type',
            'postcode',
            'postcode_sector',
            'local_authority',
            'latitude',
            'longitude',
            'status'
        ]
    )
}}

SELECT *
FROM {{ ref('int_institution') }}

{% endsnapshot %}