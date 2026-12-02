import argparse
import subprocess
from dataclasses import asdict
from pathlib import Path
from uuid import UUID

from prefect import flow, get_run_logger, task
from prefect.logging.loggers import flow_run_logger
from prefect.runtime import flow_run
from prefect.schedules import Cron

from global_indicators.config import YearRange, resolve_years
from global_indicators.ingest import add_year_arguments, ingest
from global_indicators.warehouse import LoadResult, pipeline_slot

DBT_DIR = Path(__file__).resolve().parent.parent / "dbt"
WEEKLY_REFRESH_UTC = "0 6 * * 1"


def report_failure(flow, flow_run, state) -> None:
    flow_run_logger(flow_run, flow).error(
        "Pipeline failed | run_id=%s | state=%s | %s",
        flow_run.id,
        state.name,
        state.message,
    )


@task(name="ingest-world-bank")
def ingest_task(years: YearRange, mode: str, run_id: UUID) -> LoadResult:
    return ingest(years, mode, run_id, logger=get_run_logger())


@task(name="build-and-test-dbt")
def build_task(batch_id: int, full_refresh: bool) -> None:
    logger = get_run_logger()
    command = [
        "dbt",
        "--no-use-colors",
        "build",
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(DBT_DIR),
    ]
    if full_refresh:
        command.append("--full-refresh")

    with subprocess.Popen(
        command,
        cwd=DBT_DIR.parent,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as process:
        assert process.stdout is not None
        for line in process.stdout:
            logger.info("%s", line.rstrip())
        exit_code = process.wait()
    if exit_code:
        raise RuntimeError(f"dbt build exited with code {exit_code} for raw batch {batch_id}")


@flow(name="global-economic-indicators", on_failure=[report_failure])
def economic_indicators(
    mode: str = "refresh",
    start_year: int | None = None,
    end_year: int | None = None,
    full_refresh: bool = False,
) -> dict[str, int]:
    years = resolve_years(mode, start_year, end_year)
    with pipeline_slot():
        result = ingest_task(years, mode, UUID(flow_run.id))
        build_task(result.batch_id, full_refresh)
    return asdict(result)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run or serve the WDI Prefect flow")
    add_year_arguments(parser, default_mode="refresh")
    parser.add_argument("--full-refresh", action="store_true", help="Rebuild the dbt fact")
    parser.add_argument("--serve", action="store_true", help="Serve a weekly UTC deployment")
    args = parser.parse_args()
    if args.serve:
        if args.mode != "refresh" or args.start_year or args.end_year or args.full_refresh:
            parser.error("--serve uses the default rolling refresh parameters")
        economic_indicators.serve(
            name="weekly-refresh",
            schedule=Cron(WEEKLY_REFRESH_UTC, timezone="UTC"),
            paused=False,
            global_limit=1,
            description="Refresh the five most recent calendar years each Monday at 06:00 UTC.",
        )
    else:
        economic_indicators(
            mode=args.mode,
            start_year=args.start_year,
            end_year=args.end_year,
            full_refresh=args.full_refresh,
        )


if __name__ == "__main__":
    main()
