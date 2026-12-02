select
    indicator_code,
    trim(payload ->> 'name') as indicator_name,
    display_unit,
    nullif(trim(payload ->> 'sourceNote'), '') as source_note,
    nullif(trim(payload ->> 'sourceOrganization'), '') as source_organization
from {{ source('world_bank', 'indicators') }}
