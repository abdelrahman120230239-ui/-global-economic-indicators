with pivoted as (
    select
        fact.entity_code,
        fact.observation_year,
        max(fact.indicator_value) filter (
            where fact.indicator_code = 'NY.GDP.MKTP.CD'
        ) as gdp_current_usd,
        max(fact.indicator_value) filter (
            where fact.indicator_code = 'FP.CPI.TOTL.ZG'
        ) as inflation_cpi_pct,
        max(fact.indicator_value) filter (
            where fact.indicator_code = 'SL.UEM.TOTL.ZS'
        ) as unemployment_pct,
        max(fact.indicator_value) filter (
            where fact.indicator_code = 'SP.POP.TOTL'
        ) as population_total
    from {{ ref('fct_indicator_observations') }} as fact
    inner join {{ ref('dim_entity') }} as entity on fact.entity_code = entity.entity_code
    where not entity.is_aggregate
    group by fact.entity_code, fact.observation_year
)

select
    current_year.entity_code,
    entity.entity_name,
    entity.region_name,
    entity.income_level,
    current_year.observation_year,
    current_year.gdp_current_usd,
    current_year.inflation_cpi_pct,
    current_year.unemployment_pct,
    current_year.population_total,
    current_year.gdp_current_usd / nullif(current_year.population_total, 0)
        as gdp_per_capita_current_usd,
    100 * (current_year.gdp_current_usd / nullif(prior_year.gdp_current_usd, 0) - 1)
        as nominal_usd_gdp_growth_pct
from pivoted as current_year
inner join {{ ref('dim_entity') }} as entity on current_year.entity_code = entity.entity_code
left join pivoted as prior_year
    on current_year.entity_code = prior_year.entity_code
    and current_year.observation_year = prior_year.observation_year + 1
