import os
import subprocess
from datetime import date
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from global_indicators.config import INDICATOR_UNITS, YearRange, postgres_settings
from global_indicators.report import create_report
from global_indicators.warehouse import connect, load_snapshot, pipeline_slot
from global_indicators.world_bank import Snapshot

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("RUN_POSTGRES_TESTS") != "1",
        reason="Set RUN_POSTGRES_TESTS=1 with a disposable PostgreSQL server",
    ),
]
DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
GDP = "NY.GDP.MKTP.CD"
POPULATION = "SP.POP.TOTL"
INFLATION = "FP.CPI.TOTL.ZG"
UNEMPLOYMENT = "SL.UEM.TOTL.ZS"


@pytest.fixture
def database(monkeypatch):
    name = f"wdi_test_{uuid4().hex}"
    settings = postgres_settings()
    identifier = sql.Identifier(name)
    with psycopg.connect(**settings, autocommit=True) as admin:
        admin.execute(sql.SQL("create database {}").format(identifier))
        try:
            monkeypatch.setenv("PGDATABASE", name)
            monkeypatch.setenv("DBT_SCHEMA", "analytics")
            monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
            yield
        finally:
            admin.execute(sql.SQL("drop database {} with (force)").format(identifier))


def sample_observations(rows):
    return {
        (entity, indicator, year): (value, {"value": value, "obs_status": ""})
        for entity, indicator, year, value in rows
    }


def snapshot(rows):
    return Snapshot(
        YearRange(2020, 2024),
        {
            "EGY": {
                "name": "Egypt, Arab Rep.",
                "iso2Code": "EG",
                "region": {"id": "MEA", "value": "Middle East & North Africa"},
                "incomeLevel": {"value": "Lower middle income"},
            },
            "WLD": {
                "name": "World",
                "iso2Code": "1W",
                "region": {"id": "NA", "value": "Aggregates"},
                "incomeLevel": {"value": "Aggregates"},
            },
        },
        {code: {"name": code} for code in INDICATOR_UNITS},
        sample_observations(rows),
        {code: date(2025, 4, 1) for code in INDICATOR_UNITS},
    )


def dbt_build(path):
    result = subprocess.run(
        [
            "dbt",
            "--no-use-colors",
            "--log-path",
            str(path / "logs"),
            "build",
            "--project-dir",
            str(DBT_DIR),
            "--profiles-dir",
            str(DBT_DIR),
            "--target-path",
            str(path / "target"),
        ],
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_atomic_idempotent_load_and_incremental_models(database, tmp_path):
    exact = Decimal("95.123456789012345678")
    initial = snapshot(
        [
            ("EGY", GDP, 2020, exact),
            ("EGY", GDP, 2022, 100),
            ("EGY", GDP, 2023, 120),
            ("EGY", POPULATION, 2023, 50),
            ("EGY", INFLATION, 2023, None),
            ("EGY", UNEMPLOYMENT, 2023, 5),
            ("WLD", GDP, 2023, 900),
        ]
    )

    first = load_snapshot(initial, "backfill")
    repeated = load_snapshot(initial, "backfill")
    assert first.observations_changed == 7
    assert repeated.observations_changed == 0
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        load_snapshot(snapshot([("XXX", GDP, 2023, 1)]), "refresh")

    with connect() as conn:
        assert conn.execute("select count(*) from raw.ingestion_batches").fetchone() == (2,)
        assert conn.execute("select count(*) from raw.observations").fetchone() == (7,)
        exact_row = conn.execute("""
            select indicator_value, (payload ->> 'value')::numeric
            from raw.observations where observation_year = 2020
            """).fetchone()
        assert exact_row == (exact, exact)
    dbt_build(tmp_path)

    revision = load_snapshot(
        snapshot(
            [
                ("EGY", GDP, 2022, 110),
                ("EGY", GDP, 2024, 150),
            ]
        ),
        "refresh",
    )
    assert revision.observations_changed == 2
    dbt_build(tmp_path)

    with connect() as conn:
        assert conn.execute(
            """
            select observation_year, indicator_value, last_changed_batch_id
            from analytics.fct_indicator_observations
            where entity_code = 'EGY' and indicator_code = %s
            order by observation_year
            """,
            (GDP,),
        ).fetchall() == [
            (2020, exact, first.batch_id),
            (2022, 110, revision.batch_id),
            (2023, 120, first.batch_id),
            (2024, 150, revision.batch_id),
        ]
        assert conn.execute("""
            select observation_year, round(nominal_usd_gdp_growth_pct, 2)
            from analytics.economy_year_metrics
            where entity_code = 'EGY' and observation_year in (2022, 2023)
            order by observation_year
            """).fetchall() == [(2022, None), (2023, Decimal("9.09"))]
        assert conn.execute(
            """
            select indicator_code, reporting_economies, economy_rows
            from analytics.indicator_coverage_yearly
            where observation_year = 2023 and indicator_code in (%s, %s)
            order by indicator_code
            """,
            (INFLATION, GDP),
        ).fetchall() == [(INFLATION, 0, 1), (GDP, 1, 1)]
        assert conn.execute("""
            select count(*) from analytics.economy_year_metrics where entity_code = 'WLD'
            """).fetchone() == (0,)

    report = create_report(["egy"], 2023)
    assert "Egypt, Arab Rep." in report
    assert "| EGY | 120 | — | 5.00 | 50 | 2 |" in report
    with pytest.raises(ValueError, match="Unknown or aggregate economy codes"):
        create_report(["WLD"], 2023)


def test_pipeline_lock_releases_after_failure(database):
    with pytest.raises(ValueError, match="owner failed"), pipeline_slot():
        with pytest.raises(RuntimeError, match="holds the PostgreSQL lock"), pipeline_slot():
            pytest.fail("A parallel pipeline connection acquired the lock")
        raise ValueError("owner failed")

    with pipeline_slot(), connect() as conn:
        assert conn.execute("select 1").fetchone() == (1,)
