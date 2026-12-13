from datetime import timedelta

import httpx
import pytest

from shopelt.client import SourceClient
from shopelt.ingest import IngestError, contract_violation, ingest_all, ingest_entity
from shopelt.sim.server import SimServer
from shopelt.sim.world import ENTITIES, World
from shopelt.warehouse import connect


@pytest.fixture(scope="module")
def world():
    return World(seed=11, days=30, drift_day=20)


@pytest.fixture
def server(world):
    with SimServer(world, now=world.end_dt + timedelta(days=3)) as s:
        yield s


@pytest.fixture
def con():
    with connect(":memory:") as c:
        yield c


def client_for(server, **kw):
    return SourceClient(server.url, sleep=lambda _: None, **kw)


def latest_in_raw(con, entity):
    rows = con.execute(
        f"""SELECT id, updated_at FROM raw.{entity}
            QUALIFY row_number() OVER (PARTITION BY id ORDER BY updated_at DESC) = 1"""
    ).fetchall()
    return {rid: ts for rid, ts in rows}


def api_latest(world, entity, now):
    return {v.payload["id"]: v.updated_at for v in world.snapshot(entity, now)}


def test_first_run_loads_everything_and_sets_the_watermark(con, server, world):
    results = ingest_all(con, client_for(server, page_size=100))
    for r in results:
        snap = world.snapshot(r.entity, server.now)
        assert r.status == "ok" and r.inserted == r.fetched == len(snap) and r.duplicates == 0
        assert r.watermark_after == max(v.updated_at for v in snap)
        assert latest_in_raw(con, r.entity) == api_latest(world, r.entity, server.now)


def test_running_again_with_no_new_data_inserts_nothing(con, server):
    ingest_all(con, client_for(server))
    again = ingest_all(con, client_for(server))
    assert all(r.inserted == 0 for r in again)
    assert any(r.duplicates > 0 for r in again)  # the lookback re-read recent rows
    total = con.execute("SELECT count(*) FROM raw.orders").fetchone()[0]
    assert total == len(set(con.execute("SELECT id, updated_at FROM raw.orders").fetchall()))


def day_by_day(world, lookback):
    """Run the pipeline once a day while the source's clock advances, like a real schedule."""
    with (
        SimServer(world, now=world.start_dt + timedelta(days=1)) as server,
        connect(":memory:") as con,
    ):
        client = client_for(server)
        while server.now < world.end_dt + timedelta(days=3):
            ingest_all(con, client, lookback=lookback, now=server.now)
            server.now += timedelta(days=1)
        ingest_all(con, client, lookback=lookback, now=server.now)
        return {e: (latest_in_raw(con, e), api_latest(world, e, server.now)) for e in ENTITIES}


def test_daily_runs_with_a_lookback_end_up_with_exactly_the_source_state(world):
    for entity, (raw, api) in day_by_day(world, timedelta(hours=36)).items():
        assert raw == api, entity


def test_without_a_lookback_late_visible_changes_are_lost(world):
    """The reason the lookback exists, shown rather than asserted."""
    wrong = {
        entity: sum(1 for rid, ts in api.items() if raw.get(rid) != ts)
        for entity, (raw, api) in day_by_day(world, timedelta(0)).items()
    }
    assert wrong["orders"] > 0, "the simulated lag should make a zero lookback lose updates"


def test_a_failure_midway_rolls_back_everything_and_the_rerun_recovers(con, server, world):
    server.faults.extend([0, 503, 503, 503])  # page 1 fine, then the API goes down
    client = client_for(server, page_size=50, max_retries=2)
    result = ingest_entity(con, client, "orders")
    assert result.status == "failed" and "giving up" in result.error
    assert con.execute("SELECT count(*) FROM raw.orders").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM raw._watermarks").fetchone()[0] == 0
    batch = con.execute("SELECT status, error FROM raw._batches").fetchone()
    assert batch[0] == "failed" and "503" in batch[1]

    ok = ingest_entity(con, client_for(server, page_size=50), "orders")
    assert ok.status == "ok" and ok.inserted == len(world.snapshot("orders", server.now))


def test_ingest_all_loads_what_it_can_then_raises(con, server):
    server.faults.extend([0, 500, 500, 500])  # customers fine; products fails; orders fine
    with pytest.raises(IngestError, match="1 of 3 entities failed.*products"):
        ingest_all(con, client_for(server, max_retries=2))
    assert con.execute("SELECT count(*) FROM raw.customers").fetchone()[0] > 0
    assert con.execute("SELECT count(*) FROM raw.orders").fetchone()[0] > 0
    assert con.execute("SELECT count(*) FROM raw.products").fetchone()[0] == 0


def test_full_refresh_rereads_everything_without_duplicating(con, server):
    ingest_all(con, client_for(server))
    n = con.execute("SELECT count(*) FROM raw.orders").fetchone()[0]
    refreshed = ingest_entity(con, client_for(server), "orders", full_refresh=True)
    assert refreshed.since is None and refreshed.fetched == n and refreshed.inserted == 0


def mock_client(records):
    def handler(request):
        return httpx.Response(200, json={"data": records, "next_cursor": None})

    return SourceClient(
        "http://x",
        sleep=lambda _: None,
        client=httpx.Client(transport=httpx.MockTransport(handler), base_url="http://x"),
    )


def test_records_that_cannot_be_keyed_are_quarantined_not_dropped(con):
    good = {"id": "a", "updated_at": "2026-01-01T00:00:00Z", "n": 1}
    records = [
        good,
        {"updated_at": "2026-01-01T00:00:00Z"},
        {"id": "", "updated_at": "2026-01-01T00:00:00Z"},
        {"id": "b"},
        {"id": "c", "updated_at": "last tuesday"},
        "not an object",
    ]
    result = ingest_entity(con, mock_client(records), "orders")
    assert (result.inserted, result.quarantined, result.fetched) == (1, 5, 6)
    reasons = {r[0] for r in con.execute("SELECT reason FROM raw.quarantine").fetchall()}
    assert reasons == {
        "missing or empty id",
        "missing updated_at",
        "unparseable updated_at 'last tuesday'",
        "record is not an object",
    }


def test_same_timestamp_different_payload_is_kept_but_identical_redelivery_is_not(con):
    v1 = {"id": "a", "updated_at": "2026-01-01T00:00:00Z", "status": "paid"}
    v2 = {"id": "a", "updated_at": "2026-01-01T00:00:00Z", "status": "shipped"}
    ingest_entity(con, mock_client([v1, v1, v2]), "orders")
    assert con.execute("SELECT count(*) FROM raw.orders").fetchone()[0] == 2


def test_unknown_fields_survive_in_the_raw_payload(con, server):
    ingest_entity(con, client_for(server), "orders")
    coupons = con.execute(
        "SELECT count(*) FROM raw.orders "
        "WHERE json_extract_string(payload, '$.coupon_code') IS NOT NULL"
    ).fetchone()[0]
    assert coupons > 0  # drift fields were never declared anywhere; raw kept them anyway


def test_contract_violation_function():
    assert contract_violation({"id": "x", "updated_at": "2026-01-01T00:00:00Z"}) is None
    assert contract_violation(None) == "record is not an object"
    assert contract_violation({"id": 5, "updated_at": "2026-01-01T00:00:00Z"}) == (
        "missing or empty id"
    )
