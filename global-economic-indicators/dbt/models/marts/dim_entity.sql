select
    entity_code,
    world_bank_short_code,
    entity_name,
    region_code,
    region_name,
    income_level,
    is_aggregate
from {{ ref('stg_wb_entities') }}
