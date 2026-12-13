"""Incremental extraction and loading into the raw layer.

For each entity: read the watermark, ask the API for everything changed since
``watermark - lookback``, write what is new, advance the watermark. Four properties make this
safe to run on a schedule and to re-run after a failure:

**Late data is caught by the lookback.** An API's ``updated_at`` is not the time a change
became visible: replication lag, a slow transaction, or a delayed webhook can publish a change
hours after its timestamp. A pipeline that asked only for "after my watermark" would never
see it. Re-reading ``lookback`` (default 36h, longer than the worst lag the source is known to
have) re-fetches the recent past on every run. That is wasteful by design: it trades some
re-read volume for correctness. The raw table is deduplicated, so re-reading costs no rows.

**Idempotent.** A row is keyed by (id, updated_at, payload hash). Re-delivered records are
counted as duplicates and not inserted; running the same window twice changes nothing.

**Atomic per batch.** Rows, quarantine entries and the watermark commit together. If the
extraction fails halfway (API down, retries exhausted) the transaction rolls back: no partial
batch, and the watermark has not moved, so the next run starts from the same place. The
failure itself is recorded in ``raw._batches`` outside that transaction.

**Never advances past data it did not read.** The watermark becomes the highest ``updated_at``
actually received, not the run time.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import duckdb

from shopelt.client import SourceClient, SourceError
from shopelt.sim.world import ENTITIES, iso, parse_iso

DEFAULT_LOOKBACK = timedelta(hours=36)


class IngestError(Exception):
    """One or more entities failed to load. The details are in ``raw._batches``."""


@dataclass
class IngestResult:
    entity: str
    batch_id: str
    status: str  # "ok" | "failed"
    since: datetime | None
    until: datetime | None
    pages: int = 0
    fetched: int = 0
    inserted: int = 0
    duplicates: int = 0
    quarantined: int = 0
    retries: int = 0
    watermark_before: datetime | None = None
    watermark_after: datetime | None = None
    error: str | None = None


def _sha(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()


def contract_violation(record: Any) -> str | None:
    """The minimum needed to key and order a record. Everything else is dbt's business."""
    if not isinstance(record, dict):
        return "record is not an object"
    rid = record.get("id")
    if not isinstance(rid, str) or not rid.strip():
        return "missing or empty id"
    stamp = record.get("updated_at")
    if not isinstance(stamp, str):
        return "missing updated_at"
    try:
        parse_iso(stamp)
    except ValueError:
        return f"unparseable updated_at {stamp!r}"
    return None


def get_watermark(con: duckdb.DuckDBPyConnection, entity: str) -> datetime | None:
    row = con.execute("SELECT watermark FROM raw._watermarks WHERE entity = ?", [entity]).fetchone()
    return row[0] if row else None


def ingest_entity(
    con: duckdb.DuckDBPyConnection,
    client: SourceClient,
    entity: str,
    *,
    until: datetime | None = None,
    lookback: timedelta = DEFAULT_LOOKBACK,
    full_refresh: bool = False,
    now: datetime | None = None,
) -> IngestResult:
    started = now or datetime.now(UTC)
    batch_id = f"{entity}-{started:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    before = get_watermark(con, entity)
    since = None if (before is None or full_refresh) else before - lookback
    result = IngestResult(entity, batch_id, "ok", since, until, watermark_before=before)
    retries_before = client.retries
    highest = before

    con.begin()
    try:
        for page in client.pages(
            entity, iso(since) if since else None, iso(until) if until else None
        ):
            result.pages += 1
            for record in page:
                result.fetched += 1
                if (reason := contract_violation(record)) is not None:
                    con.execute(
                        "INSERT INTO raw.quarantine VALUES (?, ?, ?, ?, ?)",
                        [entity, batch_id, reason, json.dumps(record, default=str)[:5000], started],
                    )
                    result.quarantined += 1
                    continue
                stamp = parse_iso(record["updated_at"])
                inserted = con.execute(
                    f"""
                    INSERT INTO raw.{entity}
                    SELECT ?, ?, ?::JSON, ?, ?, ?
                    WHERE NOT EXISTS (
                        SELECT 1 FROM raw.{entity}
                        WHERE id = ? AND updated_at = ? AND payload_sha = ?
                    )
                    """,
                    [
                        record["id"],
                        stamp,
                        json.dumps(record),
                        _sha(record),
                        batch_id,
                        started,
                        record["id"],
                        stamp,
                        _sha(record),
                    ],
                ).fetchone()
                if inserted and inserted[0]:
                    result.inserted += 1
                else:
                    result.duplicates += 1
                if highest is None or stamp > highest:
                    highest = stamp
        if highest is not None:
            con.execute(
                "INSERT OR REPLACE INTO raw._watermarks VALUES (?, ?, ?)",
                [entity, highest, started],
            )
        result.watermark_after = highest
        result.retries = client.retries - retries_before
        _record_batch(con, result, started)
        con.commit()
    except (SourceError, duckdb.Error) as exc:
        con.rollback()
        result.status, result.error = "failed", str(exc)
        result.watermark_after = before
        result.retries = client.retries - retries_before
        result.inserted = result.duplicates = result.quarantined = 0  # rolled back
        _record_batch(con, result, started)
    except BaseException:  # never leave a transaction open (Ctrl-C, a bug)
        con.rollback()
        raise
    return result


def _record_batch(con: duckdb.DuckDBPyConnection, r: IngestResult, started: datetime) -> None:
    con.execute(
        "INSERT INTO raw._batches VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [
            r.batch_id,
            r.entity,
            r.status,
            started,
            datetime.now(UTC),
            r.since,
            r.until,
            r.pages,
            r.fetched,
            r.inserted,
            r.duplicates,
            r.quarantined,
            r.retries,
            r.error,
        ],
    )


def ingest_all(
    con: duckdb.DuckDBPyConnection,
    client: SourceClient,
    *,
    entities: tuple[str, ...] = ENTITIES,
    until: datetime | None = None,
    lookback: timedelta = DEFAULT_LOOKBACK,
    full_refresh: bool = False,
    now: datetime | None = None,
    raise_on_failure: bool = True,
) -> list[IngestResult]:
    """Ingest every entity. One failing does not stop the others.

    By default the call raises ``IngestError`` afterwards if any failed. With
    ``raise_on_failure=False`` the per-entity results (including failures) are returned
    for the caller to inspect.
    """
    results = [
        ingest_entity(
            con, client, e, until=until, lookback=lookback, full_refresh=full_refresh, now=now
        )
        for e in entities
    ]
    failed = [r for r in results if r.status != "ok"]
    if failed and raise_on_failure:
        detail = "; ".join(f"{r.entity}: {r.error}" for r in failed)
        raise IngestError(f"{len(failed)} of {len(results)} entities failed ({detail})")
    return results
