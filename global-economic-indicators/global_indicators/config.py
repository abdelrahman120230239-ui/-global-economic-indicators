import os
from dataclasses import dataclass
from datetime import UTC, datetime

SOURCE_ID = "2"
FIRST_YEAR = 1960
REFRESH_YEARS = 5
INDICATOR_UNITS = {
    "NY.GDP.MKTP.CD": "current US$",
    "FP.CPI.TOTL.ZG": "%",
    "SL.UEM.TOTL.ZS": "%",
    "SP.POP.TOTL": "people",
}


@dataclass(frozen=True)
class YearRange:
    start: int
    end: int

    def __post_init__(self) -> None:
        current = datetime.now(UTC).year
        if not FIRST_YEAR <= self.start <= self.end <= current:
            raise ValueError(f"Years must satisfy {FIRST_YEAR} <= start <= end <= {current}")


def resolve_years(mode: str, start: int | None, end: int | None) -> YearRange:
    if mode not in {"backfill", "refresh"}:
        raise ValueError(f"Unknown mode: {mode}")
    end = datetime.now(UTC).year if end is None else end
    if start is None:
        start = FIRST_YEAR if mode == "backfill" else max(FIRST_YEAR, end - REFRESH_YEARS + 1)
    return YearRange(start, end)


def postgres_settings() -> dict:
    return {
        "host": os.environ.get("PGHOST", "127.0.0.1"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "indicators"),
        "user": os.environ.get("PGUSER", "indicators"),
        "password": os.environ.get("PGPASSWORD", ""),
        "connect_timeout": 10,
    }
