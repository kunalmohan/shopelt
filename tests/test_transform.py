import shutil
from datetime import timedelta

import pytest

from shopelt.client import SourceClient
from shopelt.ingest import ingest_all
from shopelt.sim.server import SimServer
from shopelt.sim.world import World
from shopelt.transform import DbtError, run_dbt
from shopelt.warehouse import connect


def test_build_runs_every_model_and_test_and_reports_them(built_warehouse):
    _, run, _ = built_warehouse
    assert run.success and not run.failed
    assert run.count("seed") == 1 and run.count("model") >= 10 and run.count("test") >= 30
    assert "passed" in run.summary()


def test_daily_revenue_reconciles_with_the_sources_ground_truth_to_the_cent(
    built_warehouse, big_world
):
    path, _, now = built_warehouse
    truth = big_world.truth_daily_revenue_usd(now)
    with connect(path, read_only=True) as con:
        mart = dict(
            con.execute("SELECT placed_date, revenue_usd FROM marts.mart_daily_revenue").fetchall()
        )
    assert mart == truth


def test_every_malformed_order_is_rejected_with_a_reason_and_none_reaches_the_facts(
    built_warehouse, big_world
):
    path, _, _ = built_warehouse
    with connect(path, read_only=True) as con:
        rejected = {
            r[0]: r[1]
            for r in con.execute(
                "SELECT order_id, reject_reason FROM marts.orders_rejected"
            ).fetchall()
        }
        in_facts = {r[0] for r in con.execute("SELECT order_id FROM marts.fct_orders").fetchall()}
    assert set(rejected) == big_world.bad_order_ids
    assert not (set(rejected) & in_facts) and all(rejected.values())


def test_status_counts_match_the_source(built_warehouse, big_world):
    path, _, now = built_warehouse
    with connect(path, read_only=True) as con:
        got = dict(
            con.execute("SELECT status, count(*) FROM marts.fct_orders GROUP BY status").fetchall()
        )
    assert got == big_world.truth_status_counts(now)


def test_fields_added_by_schema_drift_flow_through_without_breaking_anything(built_warehouse):
    path, _, _ = built_warehouse
    with connect(path, read_only=True) as con:
        coupons = con.execute(
            "SELECT count(*) FROM staging.stg_orders WHERE coupon_code IS NOT NULL"
        ).fetchone()[0]
        opt_in = con.execute(
            "SELECT count(*) FROM staging.stg_customers WHERE marketing_opt_in IS NOT NULL"
        ).fetchone()[0]
    assert coupons > 0 and opt_in > 0


def test_a_failing_data_test_is_reported_by_name(built_warehouse, tmp_path):
    path, _, _ = built_warehouse
    broken = tmp_path / "broken.duckdb"
    shutil.copy(path, broken)
    with connect(broken) as con:  # corrupt the staged data: a duplicated order
        con.execute("INSERT INTO staging.stg_orders SELECT * FROM staging.stg_orders LIMIT 1")
    run = run_dbt("test", broken)
    assert not run.success
    assert any("stg_orders" in n.name and "unique" in n.name for n in run.failed)
    assert "FAILED" in run.summary()


def test_a_broken_project_raises_instead_of_returning_a_misleading_result(tmp_path):
    with pytest.raises(DbtError):
        run_dbt("build", tmp_path / "x.duckdb", project_dir=tmp_path)


def table(con, name):
    return con.execute(f"SELECT * FROM {name} ORDER BY 1, 2").fetchall()


@pytest.mark.slow
def test_incremental_staging_gives_the_same_result_as_a_full_refresh(tmp_path):
    """The defining test of an incremental model: running it day by day must equal one big run."""
    world = World(seed=5, days=4, drift_day=2)
    daily, whole = tmp_path / "daily.duckdb", tmp_path / "whole.duckdb"
    end = world.end_dt + timedelta(days=2)

    with SimServer(world, now=world.start_dt + timedelta(days=1)) as server:
        client = SourceClient(server.url, sleep=lambda _: None)
        while server.now <= end:
            with connect(daily) as con:
                ingest_all(con, client, now=server.now)
            assert run_dbt("build", daily).success
            server.now += timedelta(days=1)
    with SimServer(world, now=end) as server, connect(whole) as con:
        ingest_all(con, SourceClient(server.url, sleep=lambda _: None), now=end)
    assert run_dbt("build", whole).success

    with connect(daily, read_only=True) as a, connect(whole, read_only=True) as b:
        for name in (
            "staging.stg_orders",
            "marts.fct_orders",
            "marts.mart_daily_revenue",
            "marts.orders_rejected",
        ):
            cols = "order_id, customer_id, status, currency, placed_at, updated_at"
            query = name if "mart_daily" in name or "rejected" in name else name
            if name == "staging.stg_orders":
                query = f"(SELECT {cols}, coupon_code FROM {name})"
            assert table(a, query) == table(b, query), name
