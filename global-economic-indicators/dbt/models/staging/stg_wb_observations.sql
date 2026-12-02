select
    entity_code,
    indicator_code,
    observation_year,
    indicator_value,
    nullif(payload ->> 'obs_status', '') as observation_status,
    last_changed_batch_id
from {{ source('world_bank', 'observations') }}
