select metrics.entity_code, metrics.observation_year
from {{ ref('economy_year_metrics') }} as metrics
inner join {{ ref('dim_entity') }} as entity on metrics.entity_code = entity.entity_code
where entity.is_aggregate
