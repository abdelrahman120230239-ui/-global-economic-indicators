select entity_code, indicator_code, observation_year, indicator_value
from {{ ref('fct_indicator_observations') }}
where observation_year not between 1960 and extract(year from current_timestamp at time zone 'UTC')
    or (indicator_code = 'NY.GDP.MKTP.CD' and indicator_value < 0)
    or (indicator_code = 'FP.CPI.TOTL.ZG' and indicator_value <= -100)
    or (indicator_code = 'SL.UEM.TOTL.ZS' and indicator_value not between 0 and 100)
    or (indicator_code = 'SP.POP.TOTL' and (indicator_value < 0 or indicator_value <> trunc(indicator_value)))
