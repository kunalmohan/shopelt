from datetime import timedelta
from decimal import Decimal

import pytest

from shopelt.sim.world import FX_TO_USD, REVENUE_STATUSES, World, parse_iso, usd_cents_to


@pytest.fixture(scope="module")
def world():
    return World(seed=11, days=45)


def end(world):
    return world.end_dt + timedelta(days=30)


def test_same_seed_same_world_different_seed_different_world(world):
    same = World(seed=11, days=45).truth_daily_revenue_usd(end(world))
    other = World(seed=12, days=45).truth_daily_revenue_usd(end(world))
    assert same == world.truth_daily_revenue_usd(end(world)) and same != other


def test_snapshot_shows_only_the_latest_visible_version_per_record(world):
    now = world.start_dt + timedelta(days=10)
    snap = world.snapshot("orders", now)
    ids = [v.payload["id"] for v in snap]
    assert len(ids) == len(set(ids))
    assert all(v.visible_at <= now for v in snap)
    # sorted by (updated_at, id): the order the API pages in
    assert [(v.updated_at, v.payload["id"]) for v in snap] == sorted(
        (v.updated_at, v.payload["id"]) for v in snap
    )


def test_a_late_visible_change_is_invisible_then_appears_with_an_old_timestamp(world):
    late = next(
        (oid, v)
        for oid, vs in world.versions["orders"].items()
        for v in vs
        if v.visible_at - v.updated_at > timedelta(hours=4) and v is vs[-1]
    )
    oid, version = late
    before = version.visible_at - timedelta(minutes=1)
    seen_before = {s.payload["id"]: s for s in world.snapshot("orders", before)}
    seen_after = {s.payload["id"]: s for s in world.snapshot("orders", version.visible_at)}
    assert seen_before[oid].updated_at < version.updated_at
    assert seen_after[oid].updated_at == version.updated_at
    # The timestamp of the new version is already behind the time it became visible. This is
    # exactly what a "fetch everything after my last timestamp" pipeline would miss.
    assert version.updated_at < before


def test_schema_drift_appears_only_after_the_drift_day(world):
    cutoff = world.start_dt + timedelta(days=world.drift_day)
    with_coupon = [
        v for vs in world.versions["orders"].values() for v in vs if "coupon_code" in v.payload
    ]
    assert with_coupon and all(parse_iso(v.payload["placed_at"]) >= cutoff for v in with_coupon)
    opt_in = [
        v
        for vs in world.versions["customers"].values()
        for v in vs
        if "marketing_opt_in" in v.payload
    ]
    assert opt_in and all(v.updated_at >= cutoff for v in opt_in)


def test_bad_orders_are_malformed_and_excluded_from_truth(world):
    assert world.bad_order_ids
    for oid in world.bad_order_ids:
        p = world.versions["orders"][oid][0].payload
        assert (
            any(i["quantity"] <= 0 for i in p["items"])
            or p["customer_id"] == "cus_missing"
            or p["currency"] is None
        )
    # The exclusion must be exercised: at least one bad order is in a revenue-eligible
    # status, so counting it would have changed the answer.
    now = end(world)
    eligible = [
        v.payload["id"]
        for v in world.snapshot("orders", now)
        if v.payload["id"] in world.bad_order_ids and v.payload["status"] in REVENUE_STATUSES
    ]
    assert eligible


def test_truth_revenue_counts_only_paid_shipped_delivered(world):
    now = end(world)
    paid_ids = {
        v.payload["id"]
        for v in world.snapshot("orders", now)
        if v.payload["status"] in {"paid", "shipped", "delivered"}
        and v.payload["id"] not in world.bad_order_ids
    }
    expected = Decimal(0)
    for v in world.snapshot("orders", now):
        if v.payload["id"] in paid_ids:
            cents = sum(i["quantity"] * i["unit_price_cents"] for i in v.payload["items"])
            expected += Decimal(cents) * FX_TO_USD[v.payload["currency"]] / 100
    total = sum(world.truth_daily_revenue_usd(now).values())
    assert abs(total - expected) < Decimal("0.5")  # per-day rounding only


def test_currency_conversion_round_trips_to_within_a_cent_of_usd():
    for usd in (199, 1999, 12345):
        eur = usd_cents_to("EUR", usd)
        assert abs(Decimal(eur) * FX_TO_USD["EUR"] - usd) <= Decimal("0.55")


def test_nothing_is_updated_after_the_world_ends(world):
    assert all(
        v.updated_at < world.end_dt
        for e in world.versions.values()
        for vs in e.values()
        for v in vs
    )
