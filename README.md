## Project Highlights

| Metric | Result |
|---|---:|
| Historical Observations | 70,224 |
| Historical Coverage | 1960–2025 |
| Economic Indicators | 4 |
| dbt Models | 8 |
| dbt Data Tests | 38 |
| Python Tests | 19 |
| Pipeline Refresh | Weekly |

## Explore the Project

- [Economic Analysis Report](reports/live-snapshot.md)
- [System Architecture](docs/architecture.md)
- [Data Dictionary](docs/data-dictionary.md)
- [Data Validation](docs/validation.md)

## Technology Stack

Python · SQL · PostgreSQL · dbt · Prefect · Docker · GitHub Actions

## System Architecture

```mermaid
flowchart TD
    A[World Bank API] --> B[Python Extraction]
    B --> C[Data Validation]
    C --> D[(PostgreSQL Raw Layer)]
    D --> E[dbt Staging Models]
    E --> F[dbt Analytical Models]
    F --> G[Data Quality Tests]
    G --> H[Analytics Reports]
    I[Prefect Orchestration] -.-> B
    I -.-> E
```
