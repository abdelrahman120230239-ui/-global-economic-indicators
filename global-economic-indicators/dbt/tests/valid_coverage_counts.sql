select indicator_code, observation_year
from {{ ref('indicator_coverage_yearly') }}
where economy_rows <= 0
    or reporting_economies < 0
    or missing_economies < 0
    or reporting_economies + missing_economies <> economy_rows
    or coverage_pct not between 0 and 100
