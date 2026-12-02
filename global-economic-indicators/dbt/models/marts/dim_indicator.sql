select
    indicator_code,
    indicator_name,
    display_unit,
    source_note,
    source_organization
from {{ ref('stg_wb_indicators') }}
