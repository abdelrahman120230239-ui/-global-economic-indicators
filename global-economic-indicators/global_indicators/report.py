import argparse
import os
from collections.abc import Iterable, Sequence
from decimal import Decimal

from psycopg import sql

from .warehouse import connect

DEFAULT_ECONOMIES = ("EGY", "BRA", "IND", "ZAF", "USA")


def number(value: Decimal | int | None, decimals: int = 0) -> str:
    return "—" if value is None else f"{value:,.{decimals}f}"


def table(headers: Sequence[str], rows: Iterable[Sequence[str]]) -> str:
    def row(values: Sequence[str]) -> str:
        return "| " + " | ".join(value.replace("|", r"\|") for value in values) + " |"

    return "\n".join([row(headers), row(["---"] * len(headers)), *(row(values) for values in rows)])


def create_report(economies: Sequence[str], year: int | None) -> str:
    codes = sorted({code.strip().upper() for code in economies if code.strip()})
    if not codes:
        raise ValueError("Provide at least one World Bank economy code")
    schema = sql.Identifier(os.environ.get("DBT_SCHEMA", "analytics"))
    metrics = sql.Identifier("economy_year_metrics")
    with connect() as conn:
        conn.execute("set transaction isolation level repeatable read read only")
        known = conn.execute(
            sql.SQL("select entity_code from {}.dim_entity where not is_aggregate").format(schema)
        ).fetchall()
        unknown = set(codes) - {code for (code,) in known}
        if unknown:
            raise ValueError(f"Unknown or aggregate economy codes: {', '.join(sorted(unknown))}")

        if year is None:
            result = conn.execute(
                sql.SQL("""
                    select observation_year
                    from {}.{}
                    where entity_code = any(%s)
                        and gdp_current_usd is not null
                        and inflation_cpi_pct is not null
                        and unemployment_pct is not null
                        and population_total is not null
                    group by observation_year
                    having count(*) = %s
                    order by observation_year desc
                    limit 1
                """).format(schema, metrics),
                (codes, len(codes)),
            ).fetchone()
            if result is None:
                raise ValueError("No common year has all four values; pass --year to show gaps")
            year = result[0]

        series = conn.execute(
            sql.SQL("""
                select requested.code, m.entity_name, m.gdp_current_usd, m.inflation_cpi_pct,
                    m.unemployment_pct, m.population_total, m.gdp_per_capita_current_usd
                from unnest(%s::text[]) as requested(code)
                left join {}.{} as m
                    on m.entity_code = requested.code and m.observation_year = %s
                order by requested.code
            """).format(schema, metrics),
            (codes, year),
        ).fetchall()
        coverage = conn.execute(
            sql.SQL("""
                select indicator_code, reporting_economies, economy_rows, coverage_pct
                from {}.indicator_coverage_yearly
                where observation_year = %s
                order by indicator_code
            """).format(schema),
            (year,),
        ).fetchall()
        if not coverage:
            raise ValueError(f"No observations in the economy coverage view for {year}")
        row_count, first_year, last_year, null_values = conn.execute(
            sql.SQL("""
                select count(*), min(observation_year), max(observation_year),
                    count(*) - count(indicator_value)
                from {}.fct_indicator_observations
            """).format(schema)
        ).fetchone()
        batches = conn.execute(
            """
            select batch_id, mode, start_year, end_year, observations_fetched, observations_changed
            from raw.ingestion_batches
            order by batch_id desc
            limit 5
            """
        ).fetchall()
        (releases,) = conn.execute(
            "select source_releases from raw.ingestion_batches order by batch_id desc limit 1"
        ).fetchone()

    release_dates = ", ".join(sorted(set(releases.values())))
    economy_rows = [
        (
            name or code,
            code,
            number(gdp),
            number(inflation, 2),
            number(unemployment, 2),
            number(population),
            number(gdp_per_capita),
        )
        for code, name, gdp, inflation, unemployment, population, gdp_per_capita in series
    ]
    coverage_rows = [
        (code, number(reporting), number(total), number(percent, 2))
        for code, reporting, total, percent in coverage
    ]
    return "\n".join(
        [
            "# Global Economic Indicators",
            "",
            f"The analytical fact contains **{row_count:,}** observations for **{first_year}–"
            f"{last_year}**, including {null_values:,} explicit source nulls. The latest ingestion "
            f"batch recorded World Development Indicators release **{release_dates}**.",
            "",
            f"## Economy comparison · {year}",
            "",
            table(
                (
                    "Economy",
                    "WB code",
                    "GDP (current US$)",
                    "CPI inflation (%)",
                    "Unemployment (%)",
                    "Population",
                    "GDP per capita (current US$)",
                ),
                economy_rows,
            ),
            "",
            "GDP and GDP per capita use current US dollars. Rounded values are for display. "
            "An em dash marks a missing value.",
            "",
            f"## Non-aggregate WDI coverage · {year}",
            "",
            table(
                ("Indicator", "Reporting economies", "Economy rows", "Coverage (%)"), coverage_rows
            ),
            "",
            "Coverage is the share of economy rows returned by WDI with a published value.",
            "",
            "## Recent committed ingestion batches",
            "",
            table(
                ("Batch", "Mode", "From", "To", "Fetched", "Inserted or updated"),
                (
                    (str(batch), mode, str(start), str(end), number(fetched), number(changed))
                    for batch, mode, start, end, fetched, changed in reversed(batches)
                ),
            ),
            "",
            "Data from [World Bank World Development Indicators](https://data.worldbank.org/).",
            "",
        ]
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Write a Markdown report from the dbt views")
    parser.add_argument("--economies", nargs="+", default=DEFAULT_ECONOMIES)
    parser.add_argument("--year", type=int)
    args = parser.parse_args()
    try:
        print(create_report(args.economies, args.year), end="")
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
