"""The simulated shop as a real HTTP API (standard library only).

    GET /v1/{customers|products|orders}
        ?updated_since=ISO   inclusive lower bound on updated_at
        &updated_until=ISO   exclusive upper bound
        &limit=N             page size (max 500)
        &after=CURSOR        opaque keyset cursor from the previous page
    -> {"data": [...], "next_cursor": "..." | null}

Records are returned in (updated_at, id) order and paged by keyset, not offset, so a record
changing between page requests cannot make the client skip or repeat rows.

Simulation controls (not part of the "real" API):

    GET  /_sim/clock           the API's current time
    POST /_sim/clock?now=ISO   set it
    POST /_sim/advance?hours=N move it forward

The clock decides what is visible: a change with replication lag only shows up once the
clock passes its ``visible_at``. ``faults`` is a queue of status codes (429, 500, 503) to
return for the next requests, to exercise the client's retry handling; a 0 in the queue means
"serve this request normally", which lets a test fail the second page but not the first.
"""

from __future__ import annotations

import json
import threading
from collections import deque
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from shopelt.sim.world import ENTITIES, World, iso, parse_iso

MAX_LIMIT = 500


class SimServer:
    def __init__(
        self,
        world: World,
        now: datetime | None = None,
        token: str | None = None,
        host: str = "127.0.0.1",
        port: int = 0,
    ) -> None:
        self.world = world
        self._now = now or world.end_dt
        self.token = token
        self.faults: deque[int] = deque()
        self.requests: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._httpd = ThreadingHTTPServer((host, port), self._handler())
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ lifecycle

    @property
    def now(self) -> datetime:
        with self._lock:
            return self._now

    @now.setter
    def now(self, value: datetime) -> None:
        with self._lock:
            self._now = value

    @property
    def url(self) -> str:
        host, port = self._httpd.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> SimServer:
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread:
            self._thread.join(timeout=5)

    def __enter__(self) -> SimServer:
        return self.start()

    def __exit__(self, *exc: object) -> None:
        self.stop()

    # ------------------------------------------------------------------ the API

    def page(self, entity: str, query: dict[str, list[str]]) -> dict[str, Any]:
        def one(name: str) -> str | None:
            return query[name][0] if name in query else None

        since = parse_iso(one("updated_since") or "1970-01-01T00:00:00Z")
        until = parse_iso(one("updated_until")) if one("updated_until") else None
        limit = max(1, min(int(one("limit") or 100), MAX_LIMIT))
        cursor = one("after")
        after = None
        if cursor:
            stamp, _, rid = cursor.partition("|")
            after = (parse_iso(stamp), rid)

        rows = []
        for v in self.world.snapshot(entity, self.now):
            if v.updated_at < since or (until and v.updated_at >= until):
                continue
            if after and (v.updated_at, v.payload["id"]) <= after:
                continue
            rows.append(v)
            if len(rows) > limit:
                break
        more = len(rows) > limit
        rows = rows[:limit]
        next_cursor = f"{iso(rows[-1].updated_at)}|{rows[-1].payload['id']}" if more else None
        return {"data": [v.payload for v in rows], "next_cursor": next_cursor}

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        server = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: object) -> None:  # quiet
                pass

            def _send(
                self, status: int, body: dict[str, Any], headers: dict[str, str] | None = None
            ):
                raw = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                self.wfile.write(raw)

            def _route(self, method: str) -> None:
                url = urlparse(self.path)
                query = parse_qs(url.query)
                server.requests.append({"method": method, "path": url.path, "query": query})
                if url.path.startswith("/_sim/"):
                    return self._sim(method, url.path, query)
                if server.faults and (status := server.faults.popleft()):  # 0 = serve normally
                    headers = {"Retry-After": "0"} if status == 429 else None
                    return self._send(status, {"error": f"injected {status}"}, headers)
                if server.token and self.headers.get("Authorization") != f"Bearer {server.token}":
                    return self._send(401, {"error": "invalid token"})
                parts = url.path.strip("/").split("/")
                if method != "GET" or len(parts) != 2 or parts[0] != "v1":
                    return self._send(404, {"error": "not found"})
                if parts[1] not in ENTITIES:
                    return self._send(404, {"error": f"unknown resource {parts[1]!r}"})
                try:
                    body = server.page(parts[1], query)
                except ValueError as exc:
                    return self._send(400, {"error": f"bad parameter: {exc}"})
                self._send(200, body)

            def _sim(self, method: str, path: str, query: dict[str, list[str]]) -> None:
                if path == "/_sim/clock" and method == "GET":
                    return self._send(200, {"now": iso(server.now)})
                if path == "/_sim/clock" and method == "POST" and "now" in query:
                    server.now = parse_iso(query["now"][0])
                    return self._send(200, {"now": iso(server.now)})
                if path == "/_sim/advance" and method == "POST":
                    server.now = server.now + timedelta(hours=float(query.get("hours", ["24"])[0]))
                    return self._send(200, {"now": iso(server.now)})
                self._send(404, {"error": "not found"})

            def do_GET(self) -> None:
                self._route("GET")

            def do_POST(self) -> None:
                self._route("POST")

        return Handler
