from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from itertools import batched
from pathlib import Path
from uuid import UUID

import psycopg
import simplejson
from psycopg.types.json import Jsonb

from .config import INDICATOR_UNITS, postgres_settings
from .world_bank import Snapshot

# A session-level lock coordinates CLI and Prefect runs in the same database.
PIPELINE_LOCK_ID = 294862015171
DDL_PATH = Path(__file__).with_suffix(".sql")


@dataclass(frozen=True)
class LoadResult:
    batch_id: int
    entities_fetched: int
    indicators_fetched: int
    observations_fetched: int
    observations_changed: int


def connect(*, autocommit: bool = False) -> psycopg.Connection:
    return psycopg.connect(**postgres_settings(), autocommit=autocommit)


@contextmanager
def pipeline_slot() -> Iterator[None]:
    with connect(autocommit=True) as conn:
        (locked,) = conn.execute("select pg_try_advisory_lock(%s)", (PIPELINE_LOCK_ID,)).fetchone()
        if not locked:
            raise RuntimeError("Another Global Indicators pipeline run holds the PostgreSQL lock")
        yield
    # Closing the session releases the lock, including when the run fails.


def load_snapshot(snapshot: Snapshot, mode: str, flow_run_id: UUID | None = None) -> LoadResult:
    entities = len(snapshot.entities)
    indicators = len(snapshot.indicators)
    observations = len(snapshot.observations)
    releases = {code: value.isoformat() for code, value in snapshot.releases.items()}
    with connect() as conn, conn.cursor() as cursor:
        cursor.execute(DDL_PATH.read_text(encoding="utf-8"))
        (batch_id,) = cursor.execute(
            """
            insert into raw.ingestion_batches
                (mode, start_year, end_year, source_releases, entities_fetched,
                 indicators_fetched, observations_fetched, flow_run_id)
            values (%s, %s, %s, %s, %s, %s, %s, %s)
            returning batch_id
            """,
            (
                mode,
                snapshot.years.start,
                snapshot.years.end,
                Jsonb(releases),
                entities,
                indicators,
                observations,
                flow_run_id,
            ),
        ).fetchone()
        cursor.executemany(
            """
            insert into raw.entities as current (entity_code, payload, last_changed_batch_id)
            values (%s, %s, %s)
            on conflict (entity_code) do update
            set payload = excluded.payload, last_changed_batch_id = excluded.last_changed_batch_id
            where current.payload is distinct from excluded.payload
            """,
            [
                (code, Jsonb(row, dumps=simplejson.dumps), batch_id)
                for code, row in snapshot.entities.items()
            ],
        )
        cursor.executemany(
            """
            insert into raw.indicators as current
                (indicator_code, display_unit, payload, last_changed_batch_id)
            values (%s, %s, %s, %s)
            on conflict (indicator_code) do update
            set display_unit = excluded.display_unit, payload = excluded.payload,
                last_changed_batch_id = excluded.last_changed_batch_id
            where (current.display_unit, current.payload)
                is distinct from (excluded.display_unit, excluded.payload)
            """,
            [
                (code, INDICATOR_UNITS[code], Jsonb(row, dumps=simplejson.dumps), batch_id)
                for code, row in snapshot.indicators.items()
            ],
        )
        changed = 0
        records = (
            (entity, code, year, value, Jsonb(row, dumps=simplejson.dumps), batch_id)
            for (entity, code, year), (value, row) in snapshot.observations.items()
        )
        for chunk in batched(records, 2500):
            cursor.executemany(
                """
                insert into raw.observations as current
                    (entity_code, indicator_code, observation_year, indicator_value, payload,
                     last_changed_batch_id)
                values (%s, %s, %s, %s, %s, %s)
                on conflict (entity_code, indicator_code, observation_year) do update
                set indicator_value = excluded.indicator_value, payload = excluded.payload,
                    last_changed_batch_id = excluded.last_changed_batch_id
                where (current.indicator_value, current.payload)
                    is distinct from (excluded.indicator_value, excluded.payload)
                """,
                chunk,
            )
            changed += cursor.rowcount
        cursor.execute(
            "update raw.ingestion_batches set observations_changed = %s where batch_id = %s",
            (changed, batch_id),
        )

    return LoadResult(batch_id, entities, indicators, observations, changed)
