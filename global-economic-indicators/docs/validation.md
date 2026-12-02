# Validation record

## Live World Bank runs

The [checked-in report](../reports/live-snapshot.md) was generated from PostgreSQL after the full historical load and a Prefect refresh. The API returned WDI release `2026-11-11` for all four series.

| Local run | Requested years | Fetched observations | Inserted or updated |
| --- | ---: | ---: | ---: |
| Minimum backfill into a new database | 2022–2023 | 2,128 | 2,128 |
| Identical backfill | 2022–2023 | 2,128 | 0 |
| Historical backfill into the same database | 1960–2026 | 70,224 | 68,096 |
| Prefect rolling refresh | 2022–2026 | 4,256 | 0 |

The fact contained 70,224 rows for 1960–2025, including 18,195 explicit source nulls. The 2026 requests returned observations only through 2025. For the five economies in the report, 2024 was the latest year with all four indicators present.

## Checks exercised locally

- All eight dbt models and 38 dbt data tests passed on the minimum data set, the full historical data set, and the subsequent Prefect refresh.
- All 19 Python tests passed, including PostgreSQL rollback, idempotency, historical correction handling, incremental dbt reconciliation, and the advisory lock. The unit tests use mock HTTP responses and the database tests use controlled inputs.
- A deliberately reversed year range produced a failed Prefect run, a nonzero process exit, and an error log with the run ID.
- Ruff, dependency consistency checks, dbt parsing, Compose configuration validation, and Actionlint passed locally.
- A fresh Docker Compose stack completed the live 2022–2023 backfill, adding 2,128 observations. The Prefect API and PostgreSQL services passed their health checks. This managed environment supplied its trusted HTTPS CA during the image build and live run.
- The weekly Prefect deployment registered an active Monday 06:00 UTC schedule. Two on-demand triggers of that deployment each fetched 4,256 live observations. The first added 2,128 observations beyond the Compose smoke-test years. The second changed zero observations. Both completed their dbt build and tests.
