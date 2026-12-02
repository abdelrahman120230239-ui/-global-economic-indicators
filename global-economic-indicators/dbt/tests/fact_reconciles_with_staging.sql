select
    coalesce(stage.entity_code, fact.entity_code) as entity_code,
    coalesce(stage.indicator_code, fact.indicator_code) as indicator_code,
    coalesce(stage.observation_year, fact.observation_year) as observation_year
from {{ ref('stg_wb_observations') }} as stage
full outer join {{ ref('fct_indicator_observations') }} as fact
    using (entity_code, indicator_code, observation_year)
where stage.last_changed_batch_id is distinct from fact.last_changed_batch_id
    or stage.indicator_value is distinct from fact.indicator_value
    or stage.observation_status is distinct from fact.observation_status
