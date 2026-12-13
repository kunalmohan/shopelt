from datetime import timedelta

import httpx
import pytest

from shopelt.client import SourceClient, SourceError
from shopelt.sim.server import SimServer
from shopelt.sim.world import World


@pytest.fixture(scope="module")
def world():
    return World(seed=11, days=20)


@pytest.fixture
def server(world):
    with SimServer(world, now=world.end_dt + timedelta(days=3)) as s:
        yield s


def make(server, **kw):
    delays: list[float] = []
    client = SourceClient(server.url, sleep=delays.append, **kw)
    return client, delays


def test_reads_every_page(server, world):
    client, _ = make(server, page_size=60)
    pages = list(client.pages("orders"))
    ids = [r["id"] for page in pages for r in page]
    assert len(pages) > 3 and ids == [v.payload["id"] for v in world.snapshot("orders", server.now)]


def test_transient_errors_are_retried_with_growing_backoff(server):
    server.faults.extend([500, 503, 502])
    client, delays = make(server, backoff=1.0)
    assert list(client.pages("products"))
    assert client.retries == 3 and len(delays) == 3
    # jittered exponential: each delay is within [0.5, 1.0] of 1, 2, 4
    for attempt, delay in enumerate(delays):
        assert 0.5 * 2**attempt <= delay <= 2**attempt


def test_retry_after_is_honoured(server):
    server.faults.append(429)  # the simulator answers Retry-After: 0
    client, delays = make(server, backoff=10.0)
    list(client.pages("products"))
    assert delays == [0.0]


def test_gives_up_after_max_retries_and_says_so(server):
    server.faults.extend([503] * 10)
    client, delays = make(server, max_retries=2)
    with pytest.raises(SourceError, match="giving up.*3 attempts.*503"):
        list(client.pages("products"))
    assert len(delays) == 2


def test_permanent_errors_are_not_retried(server):
    server.token = "right"
    client, delays = make(server)  # no token
    with pytest.raises(SourceError, match="401.*SHOP_API_TOKEN"):
        list(client.pages("orders"))
    assert delays == []
    server.token = None
    with pytest.raises(SourceError, match="404"):
        list(make(server)[0].pages("widgets"))


def test_connection_failures_are_retried_then_reported(server):
    url = server.url
    server.stop()
    client = SourceClient(url, max_retries=1, sleep=lambda _: None, timeout=1)
    with pytest.raises(SourceError, match="giving up.*ConnectError"):
        list(client.pages("orders"))


def handler_client(handler):
    transport = httpx.MockTransport(handler)
    return SourceClient(
        "http://x",
        client=httpx.Client(transport=transport, base_url="http://x"),
        sleep=lambda _: None,
    )


def test_non_json_and_wrong_shape_are_errors_not_empty_pages():
    with pytest.raises(SourceError, match="not JSON"):
        list(
            handler_client(lambda r: httpx.Response(200, text="<html>maintenance</html>")).pages(
                "orders"
            )
        )
    with pytest.raises(SourceError, match="shape"):
        list(handler_client(lambda r: httpx.Response(200, json={"items": []})).pages("orders"))


def test_a_cursor_that_never_advances_is_detected():
    client = handler_client(lambda r: httpx.Response(200, json={"data": [], "next_cursor": "same"}))
    with pytest.raises(SourceError, match="not advancing"):
        list(client.pages("orders"))


def test_page_cap():
    counter = iter(range(100))
    client = handler_client(
        lambda r: httpx.Response(200, json={"data": [], "next_cursor": str(next(counter))})
    )
    client.max_pages = 5
    with pytest.raises(SourceError, match="more than 5 pages"):
        list(client.pages("orders"))
