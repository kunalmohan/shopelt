from datetime import timedelta

import pytest
from typer.testing import CliRunner

from shopelt.cli import app
from shopelt.sim.server import SimServer
from shopelt.sim.world import World

runner = CliRunner()


def run(*args):
    return runner.invoke(app, [str(a) for a in args])


@pytest.fixture
def server():
    world = World(seed=3, days=8, drift_day=4)
    with SimServer(world, now=world.end_dt + timedelta(days=1)) as s:
        yield s


def test_version():
    assert "shopelt 0." in run("--version").output


def test_status_without_a_warehouse_says_what_to_do(tmp_path):
    result = run("status", "--db", tmp_path / "none.duckdb")
    assert result.exit_code == 1 and "shopelt run" in result.output


def test_ingest_only_run_then_status(server, tmp_path):
    db = tmp_path / "w.duckdb"
    result = run("run", "--db", db, "--api-url", server.url, "--skip-dbt")
    assert result.exit_code == 0, result.output
    assert "orders" in result.output and "dbt skipped" in result.output
    status = run("status", "--db", db)
    assert status.exit_code == 0 and "Watermarks" in status.output and "orders" in status.output


def test_a_rejected_token_fails_the_run_with_the_reason(server, tmp_path):
    server.token = "right"
    result = run("run", "--db", tmp_path / "w.duckdb", "--api-url", server.url, "--skip-dbt")
    assert result.exit_code == 1
    assert "SHOP_API_TOKEN" in result.output and "failed" in result.output
    ok = run(
        "run",
        "--db",
        tmp_path / "w.duckdb",
        "--api-url",
        server.url,
        "--token",
        "right",
        "--skip-dbt",
    )
    assert ok.exit_code == 0


def test_reconcile_passes_on_a_correct_warehouse_and_fails_on_a_wrong_one(
    built_warehouse, big_world
):
    path, _, now = built_warehouse
    good = run("reconcile", "--db", path, "--seed", 11, "--days", 45, "--now", now.isoformat())
    assert good.exit_code == 0 and "match the source to the cent" in good.output
    bad = run("reconcile", "--db", path, "--seed", 12, "--days", 45)
    assert bad.exit_code == 1 and "differ from the source" in bad.output


@pytest.mark.slow
def test_the_offline_demo_runs_every_day_and_reconciles(tmp_path):
    result = run("demo", "--days", 2, "--workdir", tmp_path)
    assert result.exit_code == 0, result.output
    assert "pass" in result.output and "match the source to the cent" in result.output
