from datetime import timedelta

import dagster as dg
import pytest
from dagster import DagsterInstance
from dagster_dbt import DbtCliResource

from shopelt.orchestration import (
    ShopApi,
    Warehouse,
    daily_schedule,
    dbt_executable,
    defs,
    raw_checks,
    raw_shop_data,
    rejected_rate_check,
    shop_dbt_assets,
    shop_pipeline,
)
from shopelt.sim.server import SimServer
from shopelt.sim.world import World
from shopelt.transform import DBT_DIR
from shopelt.warehouse import connect


def test_asset_graph_connects_the_raw_layer_to_dbt():
    graph = defs.resolve_asset_graph()
    keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert {"raw/customers", "raw/products", "raw/orders"} <= keys
    assert {"staging/stg_orders", "marts/fct_orders", "marts/mart_daily_revenue"} <= keys
    children = {k.to_user_string() for k in graph.get(dg.AssetKey(["raw", "orders"])).child_keys}
    assert children == {"staging/stg_orders"}
    assert len(graph.asset_check_keys) >= 30  # dbt tests surface as asset checks


def test_schedule_and_job_are_registered():
    assert daily_schedule.cron_schedule == "0 2 * * *"
    assert defs.resolve_job_def("shop_pipeline").name == "shop_pipeline"


@pytest.fixture
def env(tmp_path, monkeypatch):
    world = World(seed=3, days=8, drift_day=4)
    db = tmp_path / "w.duckdb"
    monkeypatch.setenv("SHOPELT_DB", str(db))
    with SimServer(world, now=world.end_dt + timedelta(days=1)) as server:
        yield world, server, db


def execute(server, db, token=None):
    test_defs = dg.Definitions(
        assets=[raw_shop_data, shop_dbt_assets],
        asset_checks=[*raw_checks, rejected_rate_check],
        jobs=[shop_pipeline],
        resources={
            "api": ShopApi(base_url=server.url, token=token, max_retries=0),
            "warehouse": Warehouse(path=str(db)),
            "dbt": DbtCliResource(
                project_dir=str(DBT_DIR), profiles_dir=str(DBT_DIR), dbt_executable=dbt_executable()
            ),
        },
    )
    return test_defs.resolve_job_def("shop_pipeline").execute_in_process(
        instance=DagsterInstance.ephemeral(), raise_on_error=False
    )


def raw_metadata(result):
    return {
        e.asset_key.to_user_string(): {k: v.value for k, v in e.materialization.metadata.items()}
        for e in result.get_asset_materialization_events()
        if e.asset_key.to_user_string().startswith("raw/")
    }


def test_a_scheduled_run_ingests_transforms_checks_and_matches_the_source(env):
    world, server, db = env
    result = execute(server, db)
    assert result.success

    meta = raw_metadata(result)
    assert set(meta) == {"raw/customers", "raw/products", "raw/orders"}
    assert meta["raw/orders"]["inserted"] > 100 and meta["raw/orders"]["quarantined"] == 0

    evaluations = result.get_asset_check_evaluations()
    assert len(evaluations) >= 30 and all(e.passed for e in evaluations), [
        e.check_name for e in evaluations if not e.passed
    ]
    names = {e.check_name for e in evaluations}
    assert {"quarantine_rate_is_low", "rejected_rate_is_low"} <= names

    with connect(db, read_only=True) as con:
        mart = dict(
            con.execute("SELECT placed_date, revenue_usd FROM marts.mart_daily_revenue").fetchall()
        )
    assert mart == world.truth_daily_revenue_usd(server.now)


@pytest.mark.slow
def test_a_second_run_with_no_new_data_loads_nothing_and_still_succeeds(env):
    _, server, db = env
    assert execute(server, db).success
    again = execute(server, db)
    assert again.success
    assert all(m["inserted"] == 0 for m in raw_metadata(again).values())


def test_when_ingestion_fails_dbt_does_not_run_and_the_failure_is_recorded(env):
    _, server, db = env
    server.token = "right"
    result = execute(server, db, token=None)  # the pipeline has no valid token
    assert not result.success
    errors = " ".join(
        str(e.step_failure_data.error) for e in result.all_events if e.is_step_failure
    )
    assert "assert_always_fails" in errors, errors[-600:]

    built = {e.asset_key.to_user_string() for e in result.get_asset_materialization_events()}
    assert not any(k.startswith(("marts/", "staging/")) for k in built)
    with connect(db, read_only=True) as con:
        failed = con.execute(
            "SELECT count(*) FROM raw._batches WHERE status = 'failed'"
        ).fetchone()[0]
        loaded = con.execute("SELECT count(*) FROM raw.orders").fetchone()[0]
    assert failed >= 3 and loaded == 0


@pytest.mark.slow
def test_a_failing_multi_model_dbt_test_fails_the_run_even_though_it_is_not_an_asset_check(
    env, tmp_path
):
    """dbt's multi-model (singular) tests are not Dagster checks, but they must still stop a run."""
    import shutil

    project = tmp_path / "dbt"
    shutil.copytree(DBT_DIR, project, ignore=shutil.ignore_patterns("target", "logs"))
    (project / "tests" / "assert_always_fails.sql").write_text(
        "select o.order_id from {{ ref('stg_orders') }} o, {{ ref('stg_customers') }} c limit 1\n"
    )
    world, server, db = env
    test_defs = dg.Definitions(
        assets=[raw_shop_data, shop_dbt_assets],
        jobs=[shop_pipeline],
        resources={
            "api": ShopApi(base_url=server.url, max_retries=0),
            "warehouse": Warehouse(path=str(db)),
            "dbt": DbtCliResource(
                project_dir=str(project), profiles_dir=str(project), dbt_executable=dbt_executable()
            ),
        },
    )
    result = test_defs.resolve_job_def("shop_pipeline").execute_in_process(
        instance=DagsterInstance.ephemeral(), raise_on_error=False
    )
    assert not result.success
    errors = " ".join(
        str(e.step_failure_data.error) for e in result.all_events if e.is_step_failure
    )
    assert "assert_always_fails" in errors, errors[-600:]
