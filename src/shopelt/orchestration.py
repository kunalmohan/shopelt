"""The Dagster project: assets, checks, a job and a schedule.

    raw/customers  raw/products  raw/orders     <- one Python step (DuckDB: one writer)
            |
      dbt models (staging -> intermediate -> marts) + dbt tests as asset checks

Choices worth knowing:

* **One multi-asset for all raw tables.** Dagster would otherwise run three ingestion assets in
  parallel, and DuckDB allows one writer process. A single step loads the three entities in
  turn, over one connection, and still shows up as three assets with their own metadata.
* **dbt assets come from dbt's manifest**, so the lineage graph, the descriptions and every dbt
  test (as an asset check) are Dagster's, with no duplication. The raw assets use the keys dbt
  already expects for its sources (``raw/orders`` ...), which is what connects the two halves.
* **In-process executor.** One run, one process, one DuckDB file. Parallelism buys nothing here
  and would reintroduce the writer conflict.
* **Retries** wrap the ingestion step (API outages are the common failure); the step is
  idempotent so a retry cannot duplicate data.
* The warehouse location is the ``SHOPELT_DB`` environment variable, the same one dbt's
  profile reads, so there is a single place to change it.

(No ``from __future__ import annotations`` here on purpose: Dagster inspects the annotations of
decorated functions to find their config and resource parameters, and string annotations
defeat that.)
"""

import os
import shutil
import sys
from datetime import timedelta
from pathlib import Path

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from shopelt.client import SourceClient
from shopelt.ingest import DEFAULT_LOOKBACK, IngestError, ingest_all
from shopelt.sim.world import ENTITIES
from shopelt.transform import DBT_DIR, run_dbt
from shopelt.warehouse import DEFAULT_PATH, connect

RETRY_DELAY_SECONDS = float(os.environ.get("SHOPELT_RETRY_DELAY", "30"))
REJECT_WARN_RATE = 0.02
QUARANTINE_ERROR_RATE = 0.01


# --------------------------------------------------------------------------- resources


class ShopApi(dg.ConfigurableResource):
    base_url: str = "http://127.0.0.1:8750"
    token: str | None = None
    page_size: int = 200
    max_retries: int = 5

    def client(self) -> SourceClient:
        return SourceClient(
            self.base_url, self.token, page_size=self.page_size, max_retries=self.max_retries
        )


class Warehouse(dg.ConfigurableResource):
    path: str = os.environ.get("SHOPELT_DB", str(DEFAULT_PATH))


class IngestConfig(dg.Config):
    lookback_hours: float = DEFAULT_LOOKBACK.total_seconds() / 3600
    full_refresh: bool = False


# --------------------------------------------------------------------------- raw layer


def raw_key(entity: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", entity])


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            raw_key(entity),
            group_name="raw",
            description=f"Every version of every {entity[:-1]} the API has returned, as JSON.",
            kinds={"python", "duckdb"},
        )
        for entity in ENTITIES
    ],
    retry_policy=dg.RetryPolicy(
        max_retries=2, delay=RETRY_DELAY_SECONDS, backoff=dg.Backoff.EXPONENTIAL
    ),
)
def raw_shop_data(
    context: dg.AssetExecutionContext, api: ShopApi, warehouse: Warehouse, config: IngestConfig
):
    client = api.client()
    try:
        with connect(warehouse.path) as con:
            results = ingest_all(
                con,
                client,
                lookback=timedelta(hours=config.lookback_hours),
                full_refresh=config.full_refresh,
            )
    except IngestError as exc:
        raise dg.Failure(description=str(exc)) from exc
    finally:
        client.close()
    for r in results:
        context.log.info(
            f"{r.entity}: {r.inserted} new, {r.duplicates} already loaded, "
            f"{r.quarantined} quarantined, {r.pages} pages, {r.retries} retries"
        )
        yield dg.MaterializeResult(
            asset_key=raw_key(r.entity),
            metadata={
                "batch_id": r.batch_id,
                "inserted": r.inserted,
                "duplicates_skipped": r.duplicates,
                "quarantined": r.quarantined,
                "pages": r.pages,
                "http_retries": r.retries,
                "since": str(r.since),
                "watermark": str(r.watermark_after),
            },
        )


def _quarantine_check(entity: str) -> dg.AssetChecksDefinition:
    @dg.asset_check(
        asset=raw_key(entity),
        name="quarantine_rate_is_low",
        description="Records that cannot even be keyed are rare; a spike means the API changed.",
    )
    def check(warehouse: Warehouse) -> dg.AssetCheckResult:
        with connect(warehouse.path, read_only=True) as con:
            row = con.execute(
                "SELECT fetched, quarantined, batch_id FROM raw._batches "
                "WHERE entity = ? AND status = 'ok' ORDER BY finished_at DESC LIMIT 1",
                [entity],
            ).fetchone()
        if row is None:
            return dg.AssetCheckResult(passed=False, description="no successful batch recorded")
        fetched, quarantined, batch = row
        rate = quarantined / fetched if fetched else 0.0
        return dg.AssetCheckResult(
            passed=rate <= QUARANTINE_ERROR_RATE,
            severity=dg.AssetCheckSeverity.ERROR,
            metadata={"batch_id": batch, "fetched": fetched, "quarantined": quarantined},
            description=f"{quarantined} of {fetched} records quarantined ({rate:.1%})",
        )

    return check


raw_checks = [_quarantine_check(e) for e in ENTITIES]


# --------------------------------------------------------------------------- dbt layer


class ShopTranslator(DagsterDbtTranslator):
    def get_group_name(self, dbt_resource_props) -> str | None:
        fqn = dbt_resource_props.get("fqn", [])
        return fqn[1] if len(fqn) > 2 else "staging"


dbt_project = DbtProject(project_dir=DBT_DIR)

# dagster-dbt resolves its per-run artifact folder from these variables (relative to the working
# directory by default), which would scatter target/ and logs/ wherever Dagster was started.
os.environ.setdefault("DBT_TARGET_PATH", str((Path(DBT_DIR) / "target").resolve()))
os.environ.setdefault("DBT_LOG_PATH", str(Path(DBT_DIR).resolve() / "logs"))


def dbt_executable() -> str:
    """The dbt installed next to this interpreter, so an unactivated venv works too."""
    beside = Path(sys.executable).parent / "dbt"
    return str(beside) if beside.exists() else (shutil.which("dbt") or "dbt")


def _ensure_manifest() -> None:
    """dbt's manifest drives the asset graph; build it if it is missing."""
    if not Path(dbt_project.manifest_path).exists():
        import tempfile

        run_dbt(
            "parse",
            Path(tempfile.gettempdir()) / "shopelt-parse.duckdb",
            target_path=Path(DBT_DIR) / "target",
        )


_ensure_manifest()


@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=ShopTranslator(),
)
def shop_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource, warehouse: Warehouse):
    os.environ["SHOPELT_DB"] = str(Path(warehouse.path).resolve())
    yield from dbt.cli(["build"], context=context).stream()


@dg.asset_check(
    asset=dg.AssetKey(["marts", "orders_rejected"]),
    name="rejected_rate_is_low",
    description="Share of orders that failed validation. A jump means the source changed.",
    additional_deps=[dg.AssetKey(["marts", "fct_orders"])],
)
def rejected_rate_check(warehouse: Warehouse) -> dg.AssetCheckResult:
    with connect(warehouse.path, read_only=True) as con:
        rejected = con.execute("SELECT count(*) FROM marts.orders_rejected").fetchone()[0]
        valid = con.execute("SELECT count(*) FROM marts.fct_orders").fetchone()[0]
    total = rejected + valid
    rate = rejected / total if total else 0.0
    return dg.AssetCheckResult(
        passed=rate <= REJECT_WARN_RATE,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"rejected": rejected, "valid": valid},
        description=f"{rejected} of {total} orders rejected ({rate:.1%})",
    )


# --------------------------------------------------------------------------- wiring

shop_pipeline = dg.define_asset_job(
    "shop_pipeline",
    selection=dg.AssetSelection.all(),
    executor_def=dg.in_process_executor,
    description="Ingest from the API, then build and test every dbt model.",
)

daily_schedule = dg.ScheduleDefinition(
    job=shop_pipeline, cron_schedule="0 2 * * *", execution_timezone="UTC"
)

defs = dg.Definitions(
    assets=[raw_shop_data, shop_dbt_assets],
    asset_checks=[*raw_checks, rejected_rate_check],
    jobs=[shop_pipeline],
    schedules=[daily_schedule],
    resources={
        "api": ShopApi(
            base_url=os.environ.get("SHOP_API_URL", "http://127.0.0.1:8750"),
            token=os.environ.get("SHOP_API_TOKEN"),
        ),
        "warehouse": Warehouse(),
        "dbt": DbtCliResource(
            project_dir=os.fspath(DBT_DIR),
            profiles_dir=os.fspath(DBT_DIR),
            dbt_executable=dbt_executable(),
        ),
    },
)
