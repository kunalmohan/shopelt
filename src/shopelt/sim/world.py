"""A deterministic simulated shop: the source system for the pipeline.

Real pipelines are hard to test because the source is somebody else's system. This module
generates one: customers, products and orders evolving over a number of days, with every
version of every record kept, so that the *exact* correct answer to "what was revenue on
day X?" is known and the pipeline's output can be reconciled against it.

It reproduces the problems an incremental pipeline has to survive:

* **Updates.** Orders move placed -> paid -> shipped -> delivered (-> refunded), or are
  cancelled. Each change bumps ``updated_at``. An API shows only the *current* state.
* **Late-visible changes.** About 3% of changes become visible to API clients hours after
  their ``updated_at`` (replication lag). A pipeline that remembers "I have everything up to
  time T" misses them, because their timestamp is already behind T when they appear.
* **Bad records.** About 1% of orders are malformed (non-positive quantity, unknown
  customer, missing currency). They must be quarantined, not summed into revenue.
* **Schema drift.** From ``drift_day`` new fields appear (``coupon_code`` on orders,
  ``marketing_opt_in`` on customers) without notice.

Money is integer cents; FX rates are fixed ``Decimal`` so revenue in USD is exact on both
the Python and the SQL side.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

FX_TO_USD: dict[str, Decimal] = {
    "USD": Decimal("1.0000"),
    "EUR": Decimal("1.0850"),
    "GBP": Decimal("1.2700"),
}
COUNTRY_CURRENCY = {"US": "USD", "DE": "EUR", "FR": "EUR", "GB": "GBP"}
REVENUE_STATUSES = frozenset({"paid", "shipped", "delivered"})
ENTITIES = ("customers", "products", "orders")

_CATEGORIES = ("kitchen", "garden", "office", "outdoor", "toys")
_FIRST = ("Ada", "Ben", "Chen", "Dana", "Eli", "Fay", "Gus", "Hana", "Ivo", "Jo", "Kai", "Lea")
_LAST = ("Reyes", "Okafor", "Lindqvist", "Moreau", "Tanaka", "Haddad", "Novak", "Silva")


def iso(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_iso(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


@dataclass(frozen=True)
class Version:
    """One state of a record. ``visible_at`` >= ``updated_at``; the gap is replication lag."""

    updated_at: datetime
    visible_at: datetime
    payload: dict[str, Any]


def usd_cents_to(currency: str, usd_cents: int) -> int:
    rate = FX_TO_USD[currency]
    return int((Decimal(usd_cents) / rate).quantize(Decimal(1), rounding=ROUND_HALF_UP))


class World:
    def __init__(
        self,
        seed: int = 11,
        days: int = 45,
        start: date = date(2026, 1, 1),
        drift_day: int = 20,
        orders_per_day: tuple[int, int] = (14, 30),
    ) -> None:
        self.seed, self.days, self.start, self.drift_day = seed, days, start, drift_day
        self.start_dt = datetime(start.year, start.month, start.day, tzinfo=UTC)
        self.end_dt = self.start_dt + timedelta(days=days)
        self.versions: dict[str, dict[str, list[Version]]] = {e: {} for e in ENTITIES}
        self.bad_order_ids: set[str] = set()
        self._rng = random.Random(seed)
        self._prices: dict[str, list[tuple[datetime, int]]] = {}
        self._customers: list[tuple[str, datetime]] = []
        self._build(orders_per_day)

    # ------------------------------------------------------------------ generation

    def _lag(self) -> timedelta:
        r = self._rng
        return timedelta(hours=r.uniform(4, 30)) if r.random() < 0.03 else timedelta(0)

    def _add(self, entity: str, rid: str, at: datetime, payload: dict[str, Any]) -> None:
        if at >= self.end_dt:
            return
        payload = {**payload, "updated_at": iso(at)}
        self.versions[entity].setdefault(rid, []).append(Version(at, at + self._lag(), payload))

    def _drifted(self, at: datetime) -> bool:
        return at >= self.start_dt + timedelta(days=self.drift_day)

    def _new_customer(self, n: int, at: datetime) -> None:
        r = self._rng
        cid = f"cus_{n:05d}"
        country = r.choice(("US", "US", "US", "DE", "FR", "GB"))
        name = f"{r.choice(_FIRST)} {r.choice(_LAST)}"
        payload: dict[str, Any] = {
            "id": cid,
            "email": f"{name.lower().replace(' ', '.')}.{n}@example.com",
            "name": name,
            "country": country,
            "created_at": iso(at),
        }
        if self._drifted(at):
            payload["marketing_opt_in"] = r.random() < 0.4
        self._add("customers", cid, at, payload)
        self._customers.append((cid, at))
        if r.random() < 0.08:  # the customer later changes country or email
            later = at + timedelta(days=r.uniform(2, 15), hours=r.uniform(0, 12))
            changed = {**payload, "country": r.choice(("US", "DE", "FR", "GB"))}
            changed["email"] = f"updated.{n}@example.com"
            self._add("customers", cid, later, changed)

    def _price_at(self, pid: str, at: datetime) -> int:
        price = self._prices[pid][0][1]
        for when, cents in self._prices[pid]:
            if when <= at:
                price = cents
        return price

    def _new_order(self, n: int, at: datetime) -> None:
        r = self._rng
        cid, _ = r.choice(self._customers)
        country = self.versions["customers"][cid][-1].payload["country"]
        for v in self.versions["customers"][cid]:  # the country as of the order time
            if v.updated_at <= at:
                country = v.payload["country"]
        currency = COUNTRY_CURRENCY[country]
        items = []
        for line in range(1, r.randint(1, 4) + 1):
            pid = r.choice(sorted(self._prices))
            items.append(
                {
                    "line_no": line,
                    "product_id": pid,
                    "quantity": r.randint(1, 5),
                    "unit_price_cents": usd_cents_to(currency, self._price_at(pid, at)),
                }
            )
        oid = f"ord_{n:06d}"
        order: dict[str, Any] = {
            "id": oid,
            "customer_id": cid,
            "status": "placed",
            "currency": currency,
            "placed_at": iso(at),
            "items": items,
        }
        if self._drifted(at) and r.random() < 0.25:
            order["coupon_code"] = r.choice(("SPRING10", "WELCOME", "VIP15"))
        if r.random() < 0.01:  # a malformed record the pipeline must refuse to count
            self.bad_order_ids.add(oid)
            kind = r.choice(("quantity", "customer", "currency"))
            if kind == "quantity":
                order["items"][0]["quantity"] = r.choice((0, -2))
            elif kind == "customer":
                order["customer_id"] = "cus_missing"
            else:
                order["currency"] = None
        self._add("orders", oid, at, order)
        self._lifecycle(oid, order, at)

    def _lifecycle(self, oid: str, order: dict[str, Any], placed: datetime) -> None:
        r = self._rng

        def move(status: str, at: datetime) -> None:
            self._add("orders", oid, at, {**order, "status": status})

        if r.random() < 0.05:
            move("cancelled", placed + timedelta(minutes=r.uniform(30, 1200)))
            return
        paid = placed + timedelta(minutes=r.uniform(3, 120))
        move("paid", paid)
        shipped = paid + timedelta(hours=r.uniform(6, 72))
        move("shipped", shipped)
        delivered = shipped + timedelta(days=r.uniform(1, 5))
        move("delivered", delivered)
        if r.random() < 0.04:
            move("refunded", delivered + timedelta(days=r.uniform(1, 8)))

    def _build(self, orders_per_day: tuple[int, int]) -> None:
        r = self._rng
        for p in range(1, 41):
            pid = f"prd_{p:04d}"
            base = r.randint(5, 120) * 100 - 1
            self._prices[pid] = [(self.start_dt - timedelta(days=1), base)]
            self._add(
                "products",
                pid,
                self.start_dt - timedelta(days=1),
                {
                    "id": pid,
                    "sku": f"SKU-{p:04d}",
                    "name": f"{r.choice(_CATEGORIES).title()} item {p}",
                    "category": r.choice(_CATEGORIES),
                    "price_cents": base,
                },
            )
        # product prices are USD list prices; products are created before the horizon
        for n in range(1, 61):
            self._new_customer(n, self.start_dt - timedelta(days=1, hours=r.uniform(0, 20)))
        next_customer, next_order = 61, 1
        for day in range(self.days):
            day_start = self.start_dt + timedelta(days=day)
            for _ in range(r.randint(2, 6)):
                self._new_customer(next_customer, day_start + timedelta(hours=r.uniform(0, 24)))
                next_customer += 1
            if r.random() < 0.3:  # a price change
                pid = r.choice(sorted(self._prices))
                at = day_start + timedelta(hours=r.uniform(0, 24))
                new_price = max(199, self._price_at(pid, at) + r.choice((-300, -100, 100, 300)))
                self._prices[pid].append((at, new_price))
                current = dict(self.versions["products"][pid][-1].payload)
                current["price_cents"] = new_price
                self._add("products", pid, at, current)
            times = sorted(r.uniform(0, 24) for _ in range(r.randint(*orders_per_day)))
            for hour in times:
                self._new_order(next_order, day_start + timedelta(hours=hour))
                next_order += 1
        for entity in ENTITIES:
            for versions in self.versions[entity].values():
                versions.sort(key=lambda v: v.updated_at)

    # ------------------------------------------------------------------ the API's view

    def snapshot(self, entity: str, now: datetime) -> list[Version]:
        """What an API client would see at ``now``: each record's latest *visible* version."""
        seen = []
        for versions in self.versions[entity].values():
            visible = [v for v in versions if v.visible_at <= now]
            if visible:
                seen.append(max(visible, key=lambda v: v.updated_at))
        return sorted(seen, key=lambda v: (v.updated_at, v.payload["id"]))

    # ------------------------------------------------------------------ ground truth

    def truth_daily_revenue_usd(self, now: datetime) -> dict[date, Decimal]:
        """Revenue by placement date for valid, paid-or-later, not-cancelled/refunded orders."""
        totals: dict[date, Decimal] = {}
        for v in self.snapshot("orders", now):
            p = v.payload
            if p["id"] in self.bad_order_ids or p["status"] not in REVENUE_STATUSES:
                continue
            cents = sum(i["quantity"] * i["unit_price_cents"] for i in p["items"])
            usd = Decimal(cents) * FX_TO_USD[p["currency"]] / 100
            day = parse_iso(p["placed_at"]).date()
            totals[day] = totals.get(day, Decimal(0)) + usd
        return {d: t.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP) for d, t in totals.items()}

    def truth_status_counts(self, now: datetime) -> dict[str, int]:
        counts: dict[str, int] = {}
        for v in self.snapshot("orders", now):
            if v.payload["id"] in self.bad_order_ids:
                continue
            counts[v.payload["status"]] = counts.get(v.payload["status"], 0) + 1
        return counts

    def late_versions(self) -> int:
        """How many record versions have replication lag (for tests and the docs)."""
        return sum(
            1
            for e in ENTITIES
            for vs in self.versions[e].values()
            for v in vs
            if v.visible_at > v.updated_at
        )
