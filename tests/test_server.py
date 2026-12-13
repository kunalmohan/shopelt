from datetime import timedelta

import httpx
import pytest

from shopelt.sim.server import SimServer
from shopelt.sim.world import World, iso


@pytest.fixture(scope="module")
def world():
    return World(seed=11, days=30)


@pytest.fixture
def server(world):
    with SimServer(world, now=world.end_dt + timedelta(days=5)) as s:
        yield s


def get(server, path, **params):
    return httpx.get(server.url + path, params=params, timeout=5)


def test_paging_by_keyset_returns_every_record_exactly_once(server, world):
    seen, cursor = [], None
    while True:
        params = {"limit": 50, **({"after": cursor} if cursor else {})}
        body = get(server, "/v1/orders", **params).json()
        seen += [r["id"] for r in body["data"]]
        cursor = body["next_cursor"]
        if not cursor:
            break
    expected = [v.payload["id"] for v in world.snapshot("orders", server.now)]
    assert seen == expected and len(set(seen)) == len(seen)


def test_updated_since_is_inclusive_and_until_is_exclusive(server, world):
    snap = world.snapshot("orders", server.now)
    mid = snap[len(snap) // 2].updated_at
    ids = {
        r["id"] for r in get(server, "/v1/orders", updated_since=iso(mid), limit=500).json()["data"]
    }
    assert snap[len(snap) // 2].payload["id"] in ids
    upto = {
        r["id"] for r in get(server, "/v1/orders", updated_until=iso(mid), limit=500).json()["data"]
    }
    assert snap[len(snap) // 2].payload["id"] not in upto
    assert all(v.updated_at < mid for v in snap if v.payload["id"] in upto)


def test_the_clock_controls_what_is_visible(server, world):
    early = world.start_dt + timedelta(days=3)
    r = httpx.post(server.url + "/_sim/clock", params={"now": iso(early)})
    assert r.json()["now"] == iso(early)
    rows = get(server, "/v1/orders", limit=500).json()["data"]
    assert rows and all(r["updated_at"] <= iso(early) for r in rows)
    httpx.post(server.url + "/_sim/advance", params={"hours": 48})
    assert get(server, "/_sim/clock").json()["now"] == iso(early + timedelta(hours=48))


def test_injected_faults_are_returned_once_each_then_normal_service_resumes(server):
    server.faults.extend([429, 503])
    assert get(server, "/v1/products").status_code == 429
    assert get(server, "/v1/products").status_code == 503
    assert get(server, "/v1/products").status_code == 200


def test_errors(server):
    assert get(server, "/v1/widgets").status_code == 404
    assert get(server, "/nope").status_code == 404
    assert get(server, "/v1/orders", updated_since="yesterday").status_code == 400
    server.token = "s3cret"
    assert get(server, "/v1/orders").status_code == 401
    ok = httpx.get(server.url + "/v1/orders", headers={"Authorization": "Bearer s3cret"})
    assert ok.status_code == 200


def test_limit_is_capped(server):
    assert len(get(server, "/v1/orders", limit=100000).json()["data"]) <= 500
