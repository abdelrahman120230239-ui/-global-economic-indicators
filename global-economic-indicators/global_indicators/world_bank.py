import logging
import math
import random
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime

import httpx

from .config import INDICATOR_UNITS, SOURCE_ID, YearRange

LOGGER = logging.getLogger(__name__)
BASE_URL = "https://api.worldbank.org/v2/"
RETRY_STATUS = {408, 429, 500, 502, 503, 504}


class WorldBankError(RuntimeError):
    """Raised when an API request or its response cannot be trusted."""


@dataclass(frozen=True)
class Page:
    rows: list[dict]
    release: date | None


@dataclass(frozen=True)
class Snapshot:
    years: YearRange
    entities: dict[str, dict]
    indicators: dict[str, dict]
    observations: dict[tuple[str, str, int], tuple[Decimal | int | None, dict]]
    releases: dict[str, date]


def required_text(row: object, key: str) -> str:
    if not isinstance(row, dict):
        raise ValueError(f"Expected an object containing {key}")
    value = row.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Missing {key}")
    return value


def retry_after(value: str | None) -> float:
    if not value:
        return 0
    try:
        seconds = float(value)
        return max(0, seconds) if math.isfinite(seconds) else 0
    except ValueError:
        try:
            when = parsedate_to_datetime(value)
            if when.tzinfo is None:
                when = when.replace(tzinfo=UTC)
            return max(0, (when - datetime.now(UTC)).total_seconds())
        except (ValueError, TypeError, OverflowError):
            return 0


class WorldBankClient:
    def __init__(
        self,
        http: httpx.Client,
        *,
        page_size: int = 1000,
        min_interval: float = 0.35,
        attempts: int = 5,
        max_retry_wait: float = 120,
        logger: logging.Logger | logging.LoggerAdapter = LOGGER,
    ):
        if not 1 <= page_size <= 1000 or attempts < 1 or min_interval < 0 or max_retry_wait <= 0:
            raise ValueError("Invalid World Bank client settings")
        self.http = http
        self.page_size = page_size
        self.min_interval = min_interval
        self.attempts = attempts
        self.max_retry_wait = max_retry_wait
        self.next_request = 0.0
        self.logger = logger

    def _get(self, path: str, params: Mapping[str, str | int]) -> object:
        for attempt in range(1, self.attempts + 1):
            time.sleep(max(0, self.next_request - time.monotonic()))
            self.next_request = time.monotonic() + self.min_interval
            server_wait = 0.0
            try:
                response = self.http.get(path, params=params)
            except httpx.TransportError as exc:
                failure = type(exc).__name__
            else:
                status = response.status_code
                if status == 200:
                    try:
                        return response.json(parse_float=Decimal)
                    except ValueError as exc:
                        raise WorldBankError(f"{path}: invalid JSON") from exc
                if status not in RETRY_STATUS:
                    raise WorldBankError(f"{path}: HTTP {status}")
                failure = f"HTTP {status}"
                server_wait = retry_after(response.headers.get("Retry-After"))

            if attempt == self.attempts:
                raise WorldBankError(f"{path}: {failure} after {attempt} attempts")
            if server_wait > self.max_retry_wait:
                raise WorldBankError(
                    f"{path}: {failure}, Retry-After {server_wait:.0f}s exceeds retry budget"
                )
            delay = min(self.max_retry_wait, (2 ** (attempt - 1)) + random.uniform(0, 0.5))
            delay = max(delay, server_wait)
            self.logger.warning(
                "World Bank %s page %s attempt %s: %s; retry in %.1fs",
                path,
                params["page"],
                attempt,
                failure,
                delay,
            )
            time.sleep(delay)

        raise AssertionError("Unreachable after retry loop")

    def pages(self, path: str, **params: str) -> Iterator[Page]:
        page_number = 1
        seen = 0
        expected = None
        while True:
            payload = self._get(
                path,
                {**params, "format": "json", "per_page": self.page_size, "page": page_number},
            )
            try:
                if not isinstance(payload, list) or not payload:
                    raise ValueError("Expected a World Bank response envelope")
                meta = payload[0]
                if "message" in meta:
                    raise ValueError(f"API message: {meta['message']}")
                if len(payload) != 2:
                    raise ValueError("Expected a data array")
                rows = payload[1]
                if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
                    raise ValueError("Expected an array of records")
                pages = int(meta["pages"])
                total = int(meta["total"])
                size = int(meta["per_page"])
                release_text = meta.get("lastupdated")
                release = date.fromisoformat(release_text) if release_text else None
                source = str(meta.get("sourceid", ""))
                if path.startswith("country/all/indicator/") and source != SOURCE_ID:
                    raise ValueError(f"Unexpected observation source {source!r}")
                if int(meta["page"]) != page_number or min(pages, total, size) < 1:
                    raise ValueError("Inconsistent pagination metadata or empty dataset")
                if pages != (total + size - 1) // size or page_number > pages:
                    raise ValueError("Inconsistent page count")
                signature = pages, total, size, release, source
                if expected is not None and signature != expected:
                    raise ValueError("Pagination metadata changed during extraction")
                expected = signature
                if len(rows) != min(size, total - seen):
                    raise ValueError("Unexpected number of records on page")
                seen += len(rows)
            except (KeyError, ValueError, TypeError, IndexError) as exc:
                raise WorldBankError(f"{path} page {page_number}: {exc}") from exc

            yield Page(rows, release)
            if page_number == pages:
                return
            page_number += 1

    def extract(self, years: YearRange) -> Snapshot:
        entities = {}
        entity_by_short_code = {}
        indicators = {}
        observations = {}
        releases = {}
        try:
            for page in self.pages("country"):
                for row in page.rows:
                    code = required_text(row, "id")
                    required_text(row, "name")
                    short_code = required_text(row, "iso2Code")
                    required_text(row["region"], "id")
                    required_text(row["region"], "value")
                    required_text(row["incomeLevel"], "value")
                    if code in entities:
                        raise ValueError(f"Duplicate entity {code}")
                    if short_code in entity_by_short_code:
                        raise ValueError(f"Ambiguous World Bank entity short code {short_code}")
                    entities[code] = row
                    entity_by_short_code[short_code] = code

            for code in INDICATOR_UNITS:
                metadata = [
                    row
                    for page in self.pages(f"indicator/{code}", source=SOURCE_ID)
                    for row in page.rows
                ]
                if len(metadata) != 1 or metadata[0]["id"] != code:
                    raise ValueError(f"Unexpected metadata for {code}")
                if str(metadata[0]["source"]["id"]) != SOURCE_ID:
                    raise ValueError(f"Unexpected metadata source for {code}")
                required_text(metadata[0], "name")
                indicators[code] = metadata[0]

                series_rows = 0
                for page in self.pages(
                    f"country/all/indicator/{code}",
                    source=SOURCE_ID,
                    date=f"{years.start}:{years.end}",
                ):
                    if page.release is None:
                        raise ValueError(f"Missing WDI release date for {code}")
                    releases[code] = page.release
                    for row in page.rows:
                        entity = row["countryiso3code"]
                        if entity == "":
                            short_code = required_text(row["country"], "id")
                            entity = entity_by_short_code.get(short_code)
                        year = int(required_text(row, "date"))
                        if entity not in entities:
                            raise ValueError(f"Unknown entity {entity} in {code}")
                        if row["indicator"]["id"] != code or not years.start <= year <= years.end:
                            raise ValueError(
                                f"Unexpected indicator or year in {code}/{entity}/{year}"
                            )
                        value = row["value"]
                        if value is not None and (
                            type(value) not in (int, Decimal)
                            or (isinstance(value, Decimal) and not value.is_finite())
                        ):
                            raise ValueError(f"Non-numeric value in {code}/{entity}/{year}")
                        key = (entity, code, year)
                        if key in observations:
                            raise ValueError(f"Duplicate observation {key}")
                        observations[key] = (value, row)
                        series_rows += 1
                self.logger.info(
                    "Fetched %s: %s rows, WDI release %s", code, series_rows, releases[code]
                )
            if len(set(releases.values())) != 1:
                raise ValueError("WDI release date changed between indicators")
        except (ValueError, KeyError, TypeError) as exc:
            raise WorldBankError(f"Invalid World Bank snapshot: {exc}") from exc
        return Snapshot(years, entities, indicators, observations, releases)


def extract_snapshot(
    years: YearRange, logger: logging.Logger | logging.LoggerAdapter = LOGGER
) -> Snapshot:
    with httpx.Client(
        base_url=BASE_URL,
        timeout=httpx.Timeout(30, connect=10),
        headers={"User-Agent": "global-economic-indicators/1.0", "Accept": "application/json"},
    ) as http:
        return WorldBankClient(http, logger=logger).extract(years)
