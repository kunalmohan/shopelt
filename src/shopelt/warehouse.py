"""The DuckDB warehouse: connection handling and the raw layer's tables.

The raw layer keeps every version of every record, exactly as received, as JSON. Nothing is
cleaned or typed here: that is dbt's job, and keeping the original means a transformation
bug can be fixed and replayed without going back to the source.

    raw.<entity>      one row per (id, updated_at, payload hash) ever received
    raw.quarantine    records too broken to key (no id, no usable updated_at)
    raw._batches      one row per ingest run per entity, including failures
    raw._watermarks   the highest updated_at loaded for each entity

DuckDB allows one writer process at a time, so each step opens the file, does its work and
closes it. dbt runs after ingestion has released the file, never alongside it.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb

from shopelt.sim.world import ENTITIES

DEFAULT_PATH = Path("data/warehouse.duckdb")


@contextmanager
def connect(
    path: str | Path = DEFAULT_PATH, read_only: bool = False
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open the warehouse (creating it and the raw layer if needed). Always UTC."""
    if str(path) != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path), read_only=read_only)
    try:
        con.execute("SET TimeZone = 'UTC'")
        if not read_only:
            ensure_schema(con)
        yield con
    finally:
        con.close()


def ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    for entity in ENTITIES:
        con.execute(
            f"""
            CREATE TABLE IF NOT EXISTS raw.{entity} (
                id            VARCHAR     NOT NULL,
                updated_at    TIMESTAMPTZ NOT NULL,
                payload       JSON        NOT NULL,
                payload_sha   VARCHAR     NOT NULL,
                _batch_id     VARCHAR     NOT NULL,
                _loaded_at    TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (id, updated_at, payload_sha)
            )
            """
        )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.quarantine (
            entity VARCHAR NOT NULL, batch_id VARCHAR NOT NULL, reason VARCHAR NOT NULL,
            payload VARCHAR NOT NULL, quarantined_at TIMESTAMPTZ NOT NULL
        )
        """
    )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw._batches (
            batch_id VARCHAR PRIMARY KEY, entity VARCHAR NOT NULL, status VARCHAR NOT NULL,
            started_at TIMESTAMPTZ NOT NULL, finished_at TIMESTAMPTZ,
            since TIMESTAMPTZ, until TIMESTAMPTZ,
            pages INTEGER, fetched INTEGER, inserted INTEGER, duplicates INTEGER,
            quarantined INTEGER, retries INTEGER, error VARCHAR
        )
        """
    )
    con.execute(
        "CREATE TABLE IF NOT EXISTS raw._watermarks (entity VARCHAR PRIMARY KEY, "
        "watermark TIMESTAMPTZ NOT NULL, updated_at TIMESTAMPTZ NOT NULL)"
    )
