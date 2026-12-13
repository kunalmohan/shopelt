"""The pipeline without an orchestrator: ingest, then transform and test.

Dagster (``shopelt.orchestration``) runs the same two steps with scheduling, retries and a UI.
This module is the plain version: the CLI, the offline demo and the tests use it, and it
makes the pipeline's shape easy to read.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from shopelt.client import SourceClient
from shopelt.ingest import DEFAULT_LOOKBACK, IngestResult, ingest_all
from shopelt.transform import DbtRun, run_dbt
from shopelt.warehouse import connect


@dataclass
class PipelineReport:
    ingest: list[IngestResult]
    dbt: DbtRun | None

    @property
    def success(self) -> bool:
        return all(r.status == "ok" for r in self.ingest) and (self.dbt is None or self.dbt.success)


def run_pipeline(
    client: SourceClient,
    db_path: str | Path,
    *,
    lookback: timedelta = DEFAULT_LOOKBACK,
    full_refresh: bool = False,
    until: datetime | None = None,
    now: datetime | None = None,
    transform: bool = True,
) -> PipelineReport:
    """Ingest every entity, release the warehouse, then run ``dbt build``.

    If ingestion fails, dbt is not run: building marts on a half-loaded raw layer would
    publish numbers that look fine and are wrong. The raw layer is still consistent (each
    batch is atomic), so the next run picks up where this one stopped.
    """
    with connect(db_path) as con:
        results = ingest_all(
            con,
            client,
            lookback=lookback,
            full_refresh=full_refresh,
            until=until,
            now=now,
            raise_on_failure=False,
        )
    if any(r.status != "ok" for r in results) or not transform:
        return PipelineReport(results, None)
    return PipelineReport(results, run_dbt("build", db_path, full_refresh=full_refresh))
