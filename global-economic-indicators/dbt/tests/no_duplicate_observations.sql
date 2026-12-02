select entity_code, indicator_code, observation_year
from {{ ref('fct_indicator_observations') }}
group by entity_code, indicator_code, observation_year
having count(*) > 1
