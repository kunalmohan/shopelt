import os

os.environ.setdefault("SHOPELT_RETRY_DELAY", "0")  # no real waiting in retry tests

from datetime import timedelta

import pytest

from shopelt.client import SourceClient
from shopelt.ingest import ingest_all
from shopelt.sim.server import SimServer
from shopelt.sim.world import World
from shopelt.transform import run_dbt
from shopelt.warehouse import connect


@pytest.fixture(scope="session")
def big_world():
    """A 45-day world; the same one the committed docs and numbers refer to."""
    return World(seed=11, days=45, drift_day=20)


@pytest.fixture(scope="session")
def built_warehouse(big_world, tmp_path_factory):
    """Ingest everything once and run dbt once; read-only tests share the result."""
    path = tmp_path_factory.mktemp("wh") / "w.duckdb"
    now = big_world.end_dt + timedelta(days=2)
    with SimServer(big_world, now=now) as server, connect(path) as con:
        ingest_all(con, SourceClient(server.url, page_size=300, sleep=lambda _: None), now=now)
    run = run_dbt("build", path)
    assert run.success, run.summary()
    return path, run, now
