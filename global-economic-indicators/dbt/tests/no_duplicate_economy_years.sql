select entity_code, observation_year
from {{ ref('economy_year_metrics') }}
group by entity_code, observation_year
having count(*) > 1
