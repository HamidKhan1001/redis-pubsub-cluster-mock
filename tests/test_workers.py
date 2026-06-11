"""Unit tests for individual workers (no pub/sub loop needed)."""
import pytest
import pytest_asyncio
import fakeredis.aioredis

from broker.client import Message, RedisBroker
from workers.notification import NotificationWorker
from workers.inventory import InventoryWorker, LOW_STOCK_THRESHOLD
from workers.analytics import AnalyticsWorker
from tests.conftest import make_message


@pytest_asyncio.fixture()
async def notif_worker(broker):
    return NotificationWorker("notif-1", broker)


@pytest_asyncio.fixture()
async def inv_worker(broker):
    return InventoryWorker("inv-1", broker)


@pytest_asyncio.fixture()
async def anal_worker(broker):
    return AnalyticsWorker("anal-1", broker)


# ── NotificationWorker ─────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_notif_welcome_email(notif_worker):
    await notif_worker.handle(make_message("user.signup", {"email": "a@b.com"}, "user.events"))
    assert len(notif_worker.dispatched) == 1
    assert notif_worker.dispatched[0]["type"] == "email"
    assert notif_worker.dispatched[0]["to"] == "a@b.com"


@pytest.mark.asyncio
async def test_notif_shipping_push(notif_worker):
    await notif_worker.handle(make_message("order.shipped", {"order_id": "x", "user_id": "u1"}, "notifications"))
    assert notif_worker.dispatched[0]["type"] == "push"


@pytest.mark.asyncio
async def test_notif_broadcast(notif_worker):
    await notif_worker.handle(make_message("broadcast", {"message": "Hi all"}, "notifications"))
    assert notif_worker.dispatched[0]["type"] == "broadcast"


@pytest.mark.asyncio
async def test_notif_unknown_event_no_dispatch(notif_worker):
    await notif_worker.handle(make_message("unknown.event", {}, "notifications"))
    assert len(notif_worker.dispatched) == 0


@pytest.mark.asyncio
async def test_notif_password_reset(notif_worker):
    await notif_worker.handle(make_message("user.password_reset", {"email": "x@y.com"}, "notifications"))
    assert notif_worker.dispatched[0]["subject"] == "Password reset"


# ── InventoryWorker ────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_inv_set_stock(inv_worker):
    await inv_worker.handle(make_message("inventory.set", {"sku": "A", "quantity": 100}, "inventory"))
    assert inv_worker.stock["A"] == 100


@pytest.mark.asyncio
async def test_inv_deduct_stock(inv_worker):
    inv_worker.stock["A"] = 50
    await inv_worker.handle(make_message("order.placed", {"items": [{"sku": "A", "quantity": 3}]}, "orders"))
    assert inv_worker.stock["A"] == 47


@pytest.mark.asyncio
async def test_inv_stock_never_negative(inv_worker):
    inv_worker.stock["A"] = 2
    await inv_worker.handle(make_message("order.placed", {"items": [{"sku": "A", "quantity": 10}]}, "orders"))
    assert inv_worker.stock["A"] == 0


@pytest.mark.asyncio
async def test_inv_low_stock_alert_sent(inv_worker):
    inv_worker.stock["A"] = LOW_STOCK_THRESHOLD  # exactly at threshold
    await inv_worker.handle(make_message("order.placed", {"items": [{"sku": "A", "quantity": 1}]}, "orders"))
    assert inv_worker.alerts_sent == 1


@pytest.mark.asyncio
async def test_inv_no_alert_when_stock_ok(inv_worker):
    inv_worker.stock["A"] = 100
    await inv_worker.handle(make_message("order.placed", {"items": [{"sku": "A", "quantity": 1}]}, "orders"))
    assert inv_worker.alerts_sent == 0


@pytest.mark.asyncio
async def test_inv_restock(inv_worker):
    inv_worker.stock["B"] = 3
    await inv_worker.handle(make_message("inventory.restock", {"sku": "B", "quantity": 50}, "inventory"))
    assert inv_worker.stock["B"] == 53


# ── AnalyticsWorker ────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_anal_counts_events(anal_worker):
    await anal_worker.handle(make_message("order.placed", {"total": 99.0, "user_id": "u1"}, "orders"))
    await anal_worker.handle(make_message("order.placed", {"total": 50.0, "user_id": "u2"}, "orders"))
    assert anal_worker.event_counts["order.placed"] == 2


@pytest.mark.asyncio
async def test_anal_tracks_revenue(anal_worker):
    await anal_worker.handle(make_message("order.placed", {"total": 150.0, "user_id": "u1"}, "orders"))
    assert anal_worker.revenue == 150.0


@pytest.mark.asyncio
async def test_anal_unique_users(anal_worker):
    await anal_worker.handle(make_message("user.signup", {"user_id": "u1"}, "user.events"))
    await anal_worker.handle(make_message("user.signup", {"user_id": "u1"}, "user.events"))
    await anal_worker.handle(make_message("user.signup", {"user_id": "u2"}, "user.events"))
    assert len(anal_worker.unique_users) == 2


@pytest.mark.asyncio
async def test_anal_summary_shape(anal_worker):
    summary = anal_worker.summary()
    assert "total_events" in summary
    assert "revenue" in summary
    assert "unique_users" in summary
    assert "event_breakdown" in summary
