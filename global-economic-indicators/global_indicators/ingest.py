import argparse
import logging
from collections.abc import Sequence
from dataclasses import asdict
from uuid import UUID

from .config import YearRange, resolve_years
from .warehouse import LoadResult, load_snapshot, pipeline_slot
from .world_bank import extract_snapshot

LOGGER = logging.getLogger(__name__)


def ingest(
    years: YearRange,
    mode: str,
    flow_run_id: UUID | None = None,
    *,
    logger: logging.Logger | logging.LoggerAdapter = LOGGER,
) -> LoadResult:
    logger.info("Starting %s extraction for %s–%s", mode, years.start, years.end)
    result = load_snapshot(extract_snapshot(years, logger), mode, flow_run_id)
    logger.info("Committed ingestion batch %s", asdict(result))
    return result


def add_year_arguments(parser: argparse.ArgumentParser, *, default_mode: str) -> None:
    parser.add_argument("--mode", choices=("backfill", "refresh"), default=default_mode)
    parser.add_argument("--start-year", type=int)
    parser.add_argument("--end-year", type=int)


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Load live WDI data into PostgreSQL")
    add_year_arguments(parser, default_mode="backfill")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    years = resolve_years(args.mode, args.start_year, args.end_year)
    with pipeline_slot():
        ingest(years, args.mode)


if __name__ == "__main__":
    main()
