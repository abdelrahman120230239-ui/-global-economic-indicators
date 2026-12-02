# Data dictionary

PostgreSQL keeps source records under `raw`. dbt builds the transformed relations under `analytics` by default. Entity codes are World Bank identifiers and can include territories or statistical aggregates.

## Indicator definitions

| Code | Field in the economy view | Definition | Validation |
| --- | --- | --- | --- |
| `NY.GDP.MKTP.CD` | `gdp_current_usd` | Annual GDP in current US dollars | Nonnegative when present |
| `FP.CPI.TOTL.ZG` | `inflation_cpi_pct` | Annual percentage change in consumer prices | Greater than −100% when present |
| `SL.UEM.TOTL.ZS` | `unemployment_pct` | Modeled ILO estimate as a percentage of the total labor force | 0–100 inclusive when present |
| `SP.POP.TOTL` | `population_total` | Annual total population | Nonnegative integer when present |

[GDP metadata](https://data.worldbank.org/indicator/NY.GDP.MKTP.CD) · [Inflation metadata](https://data.worldbank.org/indicator/FP.CPI.TOTL.ZG) · [Unemployment metadata](https://data.worldbank.org/indicator/SL.UEM.TOTL.ZS) · [Population metadata](https://data.worldbank.org/indicator/SP.POP.TOTL)

## Raw tables

| Relation | Grain and primary key | Other columns |
| --- | --- | --- |
| `raw.ingestion_batches` | One committed ingestion transaction, `batch_id` | `loaded_at` is a PostgreSQL timestamp with time zone. `mode`, `start_year`, and `end_year` describe the requested window. `source_releases` is a JSON map of indicator code to WDI release date. `entities_fetched`, `indicators_fetched`, `observations_fetched`, and `observations_changed` are integer counts. `flow_run_id` is a nullable Prefect UUID. |
| `raw.entities` | One row per `entity_code` | `payload` is the latest catalog record stored as JSONB. `last_changed_batch_id` references the batch that inserted or last changed the row. |
| `raw.indicators` | One row per `indicator_code` | `payload` is the latest WDI indicator definition stored as JSONB. `display_unit` is the project label, and `last_changed_batch_id` references the batch. |
| `raw.observations` | One row per `(entity_code, indicator_code, observation_year)` | `indicator_value` is nullable PostgreSQL numeric. `payload` is the source record as JSONB. `last_changed_batch_id` references the batch. Both codes reference their raw metadata tables. |

Observation counts include explicit null measurements when returned by the source. The changed count includes inserts and updates to either the numeric value or the JSON payload. An empty or unstable extraction fails before any batch is recorded.

## Staging and dimensions

| Relation | Grain | Columns |
| --- | --- | --- |
| `stg_wb_entities`, `dim_entity` | `entity_code` | `world_bank_short_code`, `entity_name`, `region_code`, `region_name`, `income_level`, `is_aggregate`. The boolean is derived from the catalog's `region.id = 'NA'` aggregate marker. |
| `stg_wb_indicators`, `dim_indicator` | `indicator_code` | `indicator_name`, `display_unit`, nullable `source_note` and `source_organization` from WDI metadata. |
| `stg_wb_observations`, `fct_indicator_observations` | `(entity_code, indicator_code, observation_year)` | Nullable `indicator_value` and `observation_status`, plus `last_changed_batch_id`. Blank upstream status becomes SQL null. The fact is incremental, and the staging relation is a view. |

## Analytical views

| Relation | Grain | Columns |
| --- | --- | --- |
| `economy_year_metrics` | One row per non-aggregate `(entity_code, observation_year)` | Current `entity_name`, `region_name`, `income_level`, the four indicator fields above, and derived `gdp_per_capita_current_usd` and `nominal_usd_gdp_growth_pct`. |
| `indicator_coverage_yearly` | `(indicator_code, observation_year)` for non-aggregate WDI rows | `indicator_name`, `economy_rows`, `reporting_economies`, `missing_economies`, and `coverage_pct`. |

GDP per capita divides current US-dollar GDP by same-year population. Nominal USD GDP growth uses `100 × (GDPᵧ / GDPᵧ₋₁ − 1)` and requires the preceding calendar year's GDP. A missing input or zero denominator returns SQL null. Coverage is the percentage of returned economy rows with a numeric measurement, rounded to two decimal places.
