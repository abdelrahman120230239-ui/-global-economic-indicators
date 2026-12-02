select
    fact.indicator_code,
    indicator.indicator_name,
    fact.observation_year,
    count(*) as economy_rows,
    count(fact.indicator_value) as reporting_economies,
    count(*) - count(fact.indicator_value) as missing_economies,
    round(100.0 * count(fact.indicator_value) / count(*), 2) as coverage_pct
from {{ ref('fct_indicator_observations') }} as fact
inner join {{ ref('dim_entity') }} as entity on fact.entity_code = entity.entity_code
inner join {{ ref('dim_indicator') }} as indicator on fact.indicator_code = indicator.indicator_code
where not entity.is_aggregate
group by fact.indicator_code, indicator.indicator_name, fact.observation_year
