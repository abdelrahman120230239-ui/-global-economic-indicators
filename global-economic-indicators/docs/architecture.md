# Architecture and data flow

## Runtime architecture

```mermaid
flowchart LR
    dev["CLI or Prefect UI"]
    wb["World Bank Indicators API v2"]
    report["Markdown report and SQL queries"]

    subgraph compose["Docker Compose"]
        prefect["Prefect API and UI"]
        runner["One-off runner or weekly scheduler"]
        python["Python extraction and load"]
        dbt["dbt Core build and data tests"]
        warehouse[("PostgreSQL 16")]
        state[("Prefect state volume")]

        prefect --- state
        prefect <-->|"Run states and logs"| runner
        runner --> python
        runner --> dbt
        python -->|"Atomic upserts"| warehouse
        dbt <-->|"Reads, models, and tests"| warehouse
    end

    dev --> prefect
    dev --> runner
    wb -->|"Paginated WDI data and metadata"| python
    warehouse -->|"Read-only analytical queries"| report
```

The loader and orchestrated builds share a database-level advisory lock, acquired before extraction. This serializes commits and dbt builds across pipeline entry points. A concurrent CLI run fails promptly with a lock message. The Prefect deployment also limits active scheduled runs to one.

## Model lineage

```mermaid
flowchart LR
    api["API observations and catalog"]

    subgraph raw["PostgreSQL raw schema"]
        ro["observations"]
        re["entities"]
        ri["indicators"]
        rb["ingestion_batches"]
    end

    subgraph analytics["dbt analytics schema"]
        so["stg_wb_observations"]
        se["stg_wb_entities"]
        si["stg_wb_indicators"]
        fact["fct_indicator_observations"]
        de["dim_entity"]
        di["dim_indicator"]
        eco["economy_year_metrics"]
        cov["indicator_coverage_yearly"]
    end

    api --> ro & re & ri & rb
    ro --> so --> fact
    re --> se --> de
    ri --> si --> di
    fact --> eco & cov
    de --> eco & cov
    di --> cov
    rb --> report["Markdown report"]
    fact --> report
    eco --> report
    cov --> report
```

1. Extract entity metadata, four indicator definitions, and the annual observation pages for the requested year range. Validate page counts, natural keys, and source releases before loading.
2. Insert a batch record and upsert raw rows in one PostgreSQL transaction. Compare payload and numeric values with null-safe SQL. Changed observations receive the new batch ID, and unchanged rows retain their previous marker.
3. Normalize names, status fields, and aggregate classifications in staging. dbt merges raw observation changes newer than the fact's highest processed batch ID. A stable first build or full refresh reads all retained rows.
4. Query current entity and indicator dimensions alongside the long fact. Economy and coverage views apply aggregate filtering at query time, so catalog changes flow through without rewriting the fact.
5. Await dbt model and test completion. Prefect records task output and flags failed runs with their IDs. The optional report runs read-only SQL after a successful build.

## Recovery

A failed extraction writes no raw batch. A failed PostgreSQL load rolls back the batch and all data writes together. When dbt fails after ingestion commits, the raw changes remain available for recovery. Requery the failed Prefect run for the batch ID and dbt output before a retry.

The fact watermark relies on serialized loader batches and immutable batch IDs. Use a dbt full refresh after administrative raw edits that bypass the loader or after rebuilding the raw schema. Reserve manual dbt writes for periods when the Prefect pipeline is idle.
