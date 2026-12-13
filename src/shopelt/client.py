"""HTTP client for the shop API: pagination, retries, and failures that explain themselves.

What it handles, and what it deliberately does not:

* **Transient failures** (429, 500, 502, 503, 504, timeouts, dropped connections) are
  retried with exponential backoff and jitter, up to ``max_retries`` times. A ``Retry-After``
  header is honoured instead of the computed delay.
* **Permanent failures** (400, 401, 403, 404) are *not* retried: repeating a bad request
  only delays the error. 401 and 403 say to check the token.
* **Malformed responses** (not JSON, no ``data`` list) raise rather than being treated as an
  empty page, because an empty page would silently end the extraction and advance the
  watermark past data that was never read.
* **Runaway pagination**: a cursor that does not change, or more pages than ``max_pages``,
  raises instead of looping forever.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Iterator
from typing import Any

import httpx

RETRYABLE = frozenset({429, 500, 502, 503, 504})


class SourceError(Exception):
    """Reading from the source failed in a way the caller should record and surface."""


class SourceClient:
    def __init__(
        self,
        base_url: str,
        token: str | None = None,
        *,
        page_size: int = 200,
        max_retries: int = 5,
        backoff: float = 0.5,
        backoff_cap: float = 30.0,
        max_pages: int = 10_000,
        timeout: float = 15.0,
        sleep: Callable[[float], None] = time.sleep,
        client: httpx.Client | None = None,
    ) -> None:
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._http = client or httpx.Client(base_url=base_url, headers=headers, timeout=timeout)
        self.page_size, self.max_retries = page_size, max_retries
        self.backoff, self.backoff_cap, self.max_pages = backoff, backoff_cap, max_pages
        self._sleep = sleep
        self.retries = 0  # how many retries this client has performed (for run reports)

    def close(self) -> None:
        self._http.close()

    # ------------------------------------------------------------------ requests

    def _delay(self, attempt: int, response: httpx.Response | None) -> float:
        if response is not None and (after := response.headers.get("Retry-After")):
            try:
                return min(float(after), self.backoff_cap)
            except ValueError:
                pass
        base = min(self.backoff_cap, self.backoff * 2**attempt)
        return base * (0.5 + random.random() / 2)

    def _get(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        last = "no attempt made"
        for attempt in range(self.max_retries + 1):
            response: httpx.Response | None = None
            try:
                response = self._http.get(path, params=params)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last = f"{type(exc).__name__}: {exc}"
            else:
                if response.status_code == 200:
                    return self._body(response)
                if response.status_code not in RETRYABLE:
                    raise SourceError(self._explain(response))
                last = f"HTTP {response.status_code}"
            if attempt < self.max_retries:
                self.retries += 1
                self._sleep(self._delay(attempt, response))
        raise SourceError(f"giving up on {path} after {self.max_retries + 1} attempts ({last})")

    @staticmethod
    def _explain(response: httpx.Response) -> str:
        status = response.status_code
        hint = {
            401: " (the API token was rejected: check SHOP_API_TOKEN)",
            403: " (the token is valid but not allowed to read this resource)",
        }.get(status, "")
        return f"HTTP {status} from {response.request.url.path}{hint}: {response.text[:200]}"

    @staticmethod
    def _body(response: httpx.Response) -> dict[str, Any]:
        try:
            body = response.json()
        except ValueError as exc:
            raise SourceError(
                f"the API returned 200 but not JSON: {response.text[:100]!r}"
            ) from exc
        if not isinstance(body, dict) or not isinstance(body.get("data"), list):
            raise SourceError(f"unexpected response shape (no 'data' list): {str(body)[:100]}")
        return body

    # ------------------------------------------------------------------ pagination

    def pages(
        self, entity: str, since: str | None = None, until: str | None = None
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield each page of records for ``entity`` with updated_at in [since, until)."""
        params: dict[str, Any] = {"limit": self.page_size}
        if since:
            params["updated_since"] = since
        if until:
            params["updated_until"] = until
        seen_cursors: set[str] = set()
        for _ in range(self.max_pages):
            body = self._get(f"/v1/{entity}", params)
            yield body["data"]
            cursor = body.get("next_cursor")
            if not cursor:
                return
            if cursor in seen_cursors:
                raise SourceError(f"pagination is not advancing (cursor {cursor!r} repeated)")
            seen_cursors.add(cursor)
            params["after"] = cursor
        raise SourceError(f"more than {self.max_pages} pages for {entity}; refusing to continue")
