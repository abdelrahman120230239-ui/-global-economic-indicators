# Global Economic Indicators: Automated Analytics Pipeline

An end-to-end ELT project that turns annual World Bank data into a queryable PostgreSQL warehouse. Python extracts the source data, dbt Core builds and tests the analytical layer, and Prefect runs the pipeline on demand or on a weekly schedule.

[Live-data report](reports/live-snapshot.md) · [Architecture and data flow](docs/architecture.md) · [Data dictionary](docs/data-dictionary.md) · [Validation record](docs/validation.md)

| Indicator | WDI code | Unit |
| --- | --- | --- |
| GDP | `NY.GDP.MKTP.CD` | Current US dollars |
| Consumer price inflation | `FP.CPI.TOTL.ZG` | Annual percent |
| Unemployment, modeled ILO estimate | `SL.UEM.TOTL.ZS` | Percent of total labor force |
| Population | `SP.POP.TOTL` | People |

## Run locally

Requires Docker with Compose v2 and HTTPS access to `api.worldbank.org`. The example uses local development credentials and exposes PostgreSQL and the Prefect UI on loopback.

```bash
cp .env.example .env
docker compose --profile run build pipeline
docker compose --profile run run --rm pipeline \
  python -m global_indicators.flow --mode backfill --start-year 2022 --end-year 2023
docker compose --profile run run --rm pipeline \
  python -m global_indicators.report --year 2023 > reports/latest.md
```

The first run creates the raw tables, captures live WDI observations, builds dbt models, and runs their data tests. Open `reports/latest.md` for the economy comparison, indicator coverage, and committed load counts. See flow and task logs in Prefect at http://127.0.0.1:4200.

On the same database, load all available history and then start the weekly deployment.

```bash
docker compose --profile run run --rm pipeline \
  python -m global_indicators.flow --mode backfill
docker compose --profile schedule up -d scheduler
docker compose logs -f scheduler
```

The deployment runs Mondays at 06:00 UTC and refreshes the five calendar years ending in the current UTC year. Trigger it from the Prefect UI to run immediately. Keep the scheduler service running for scheduled runs to execute. Use `docker compose --profile schedule down` when finished. Named volumes persist by default.

## Run the underlying ELT steps

Use Python 3.12 and PostgreSQL 16. Start PostgreSQL with the Compose file or use an existing development instance where your role can create schemas and tables. Set the connection variables to match your instance.

```bash
docker compose up -d --wait postgres
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

export PGHOST=127.0.0.1 PGPORT=5432 PGDATABASE=indicators   PGUSER=indicators PGPASSWORD=indicators_dev_only
export DBT_SEND_ANONYMOUS_USAGE_STATS=false

python -m global_indicators.ingest --start-year 2022 --end-year 2023
dbt build --project-dir dbt --profiles-dir dbt
python -m global_indicators.report --economies EGY IND USA --year 2023
```

Use `python -m global_indicators.flow --mode backfill` to run both steps through Prefect. A local ephemeral Prefect server starts when `PREFECT_API_URL` is unset. For the Compose setup, `.env` controls published ports and database credentials.

## Query the warehouse

```sql
select
    observation_year,
    round(gdp_per_capita_current_usd, 2) as gdp_per_capita_usd,
    inflation_cpi_pct,
    unemployment_pct
from analytics.economy_year_metrics
where entity_code = 'EGY'
  and observation_year between 2015 and 2023
order by observation_year;
```

```sql
select observation_year, indicator_code, reporting_economies,
       missing_economies, coverage_pct
from analytics.indicator_coverage_yearly
where observation_year between 2020 and 2025
order by observation_year desc, coverage_pct, indicator_code;
```

The report defaults to the latest year in which every selected economy has all four values. Pass `--year` to inspect an incomplete year. Its coverage denominator is the number of rows returned by WDI for non-aggregate economies in that series and year.

## Provenance and refresh behavior

- The public World Bank Indicators API v2 supplies observations from World Development Indicators, source ID `2`, alongside the entity catalog and definitions. Each load records the API's `lastupdated` date per series. [API documentation](https://datahelpdesk.worldbank.org/knowledgebase/articles/889392).
- The client requests pages sequentially with a 350 ms minimum interval, a 10-second connect timeout, and a 30-second read timeout. Transient HTTP and transport errors get at most five total attempts per page with jittered backoff. The client honors `Retry-After` within a 120-second per-retry budget and fails safely when the requested wait exceeds it.
- `backfill` defaults to 1960 through the current UTC year. `refresh` defaults to a five-year overlap. Either accepts inclusive `--start-year` and `--end-year` overrides. Run a full source backfill periodically to capture revisions outside the overlap.
- Ingestion validates pagination, source release consistency, natural keys, and duplicate records before writing. Metadata, raw observations, and the batch record commit together. Repeated data leaves observation values and change markers intact and adds a batch audit row.
- dbt merges newly inserted or revised observations using the last changed batch ID and the entity–indicator–year key. Build a replacement fact from the current raw tables with `--full-refresh` on the Prefect CLI or the dbt command. A source backfill and a dbt full refresh address different recovery cases.
- Blank three-letter codes are resolved against the unambiguous World Bank short code in the entity catalog. Records keep their upstream JSON payloads in `raw`. Economy metrics and coverage exclude entities flagged as aggregates by the catalog.

## Data quality and CI

PostgreSQL enforces raw primary keys, foreign keys and required identifiers. dbt tests key uniqueness, nullability, relationships, valid ranges, source-to-fact reconciliation, aggregate exclusion, and coverage arithmetic. Null measurements from WDI remain available for coverage analysis.

GitHub Actions runs Ruff, pytest, a PostgreSQL-backed dbt integration test, dbt parsing, and Compose validation on pushes and pull requests. Use the workflow's `run_live` option to run a separate WDI smoke test and download its generated report. The normal CI suite uses controlled test inputs and remains independent of WDI availability.

```bash
python -m pip install -r requirements-dev.txt
ruff check . && ruff format --check .
python -m pytest -q
RUN_POSTGRES_TESTS=1 python -m pytest -q -m integration
docker compose --env-file .env.example --profile run --profile schedule config -q
```

The integration command creates and drops its own database on the configured test server and requires a role with `CREATEDB`. dbt runs against that database and a temporary target directory.

## Limitations

- WDI availability varies by series, economy, and year. The current year can be absent, and published values can be revised in future releases.
- Raw tables retain the latest payload per key. A later response that omits a key leaves the existing row in place. Reconstructing historical publication vintages requires an external snapshot store.
- Entity classifications come from the current catalog. Older annual records can appear under an economy's current region or income group.
- GDP is nominal and expressed in current US dollars. Nominal USD GDP growth can reflect inflation and exchange-rate moves. CPI inflation can be negative. Modeled unemployment depends on the source methodology. [World Development Indicators metadata](https://databank.worldbank.org/source/world-development-indicators).
- The deployment is sized for four annual series in a single PostgreSQL database. A raw commit is atomic, while dbt commits its models independently. Treat a successful Prefect run as the operating signal that the build and checks finished.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| World Bank rate limit or transient outage | Follow the bounded retries in the ingestion logs. Run again after the API recovers or the advertised cooldown expires. |
| Inconsistent pages, release dates, or unexpected entity codes | Retry after the source stabilizes. If the error persists, inspect the named endpoint and the catalog before changing parsing rules. |
| HTTPS certificate error behind a corporate proxy | Install or mount the trusted CA bundle. On native Python, set `SSL_CERT_FILE` to that bundle. For a proxied Docker build, make the trusted bundle available to pip during the build and to the runtime HTTP client as needed. Keep TLS verification enabled. |
| PostgreSQL authentication or connection error | Check the host port and credentials in `.env` or your shell. An existing PostgreSQL volume keeps its original role credentials. |
| dbt failure after a raw commit | Inspect the failed dbt step and raw batch ID in the Prefect logs. Fix the model or investigate the source value. Rerun the flow to pick up committed changes, or run dbt directly while no pipeline run is active. |
| Another run holds the PostgreSQL lock | Wait for the active workflow to finish before retrying. Run manual dbt builds outside the orchestrated schedule to avoid overlapping writes. |
| Deployment shows scheduled runs without progress | Check `docker compose ps` and `docker compose logs scheduler`. The Prefect API and the scheduler service both need to be running. |

## Repository map

| Path | Contents |
| --- | --- |
| `global_indicators/` | API client, transactional PostgreSQL loader, CLI, Prefect flow, and report generator |
| `dbt/` | Source declarations, staging views, incremental fact, marts, and data tests |
| `tests/` | API/validation unit tests and PostgreSQL/dbt integration tests |
| `Dockerfile`, `compose.yaml` | Pipeline image, PostgreSQL, Prefect API, and optional scheduler |
| `.github/workflows/ci.yml` | Automated checks and opt-in live smoke test |
| `docs/`, `reports/` | Architecture, data dictionary, validation record, and live-data report |
