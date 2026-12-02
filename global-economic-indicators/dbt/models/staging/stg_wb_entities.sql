select
    entity_code,
    payload ->> 'iso2Code' as world_bank_short_code,
    trim(payload ->> 'name') as entity_name,
    payload -> 'region' ->> 'id' as region_code,
    trim(payload -> 'region' ->> 'value') as region_name,
    trim(payload -> 'incomeLevel' ->> 'value') as income_level,
    payload -> 'region' ->> 'id' = 'NA' as is_aggregate
from {{ source('world_bank', 'entities') }}
