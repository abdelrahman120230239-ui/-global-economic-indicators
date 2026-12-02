{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['entity_code', 'indicator_code', 'observation_year'],
        on_schema_change='fail',
        indexes=[
            {'columns': ['entity_code', 'indicator_code', 'observation_year'], 'unique': true},
            {'columns': ['last_changed_batch_id']}
        ]
    )
}}

select
    entity_code,
    indicator_code,
    observation_year,
    indicator_value,
    observation_status,
    last_changed_batch_id
from {{ ref('stg_wb_observations') }}
{% if is_incremental() %}
where last_changed_batch_id > (
    select coalesce(max(last_changed_batch_id), 0)
    from {{ this }}
)
{% endif %}
