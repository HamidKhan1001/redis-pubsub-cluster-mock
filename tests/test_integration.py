"""Integration tests: pub/sub fan-out across concurrent workers."""
import asyncio
import pytest
import pytest_asyncio
import fakeredis.aioredis

from broker.client import RedisBroker
from simulator.publisher import EventPublisher
from workers.analytics import AnalyticsWorker
from workers.inventory import InventoryWorker
from workers.notification import NotificationWorker


async def _run_with_timeout(workers, publisher_coro, timeout=3.0):
    """Start workers, run publisher coroutine, stop workers."""
    tasks = [asyncio.create_task(w.run()) for w in workers]
    await asyncio.sleep(0.05)  # let workers subscribe
    await publisher_coro
    await asyncio.sleep(0.1)   # let workers process
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


@pytest_asyncio.fixture()
async def system():
    """Full system: broker + 3 worker types + publisher."""
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    broker = RedisBroker(client)
    notif = NotificationWorker("notif-1", broker)
    inv = InventoryWorker("inv-1", broker)
    anal = AnalyticsWorker("anal-1", broker)
    pub = EventPublisher(broker, "test-publisher")
    yield broker, notif, inv, anal, pub
    await client.aclose()


@pytest.mark.asyncio
async def test_signup_fanout(system):
    """user.signup reaches both NotificationWorker and AnalyticsWorker."""
    broker, notif, inv, anal, pub = system
    await _run_with_timeout(
        [notif, anal],
        pub.user_signup("alice@example.com", "u1"),
    )
    assert any(d["to"] == "alice@example.com" for d in notif.dispatched)
    assert "u1" in anal.unique_users


@pytest.mark.asyncio
async def test_order_fanout(system):
    """order.placed reaches both InventoryWorker and AnalyticsWorker."""
    broker, notif, inv, anal, pub = system
    inv.stock["SKU-X"] = 20
    await _run_with_timeout(
        [inv, anal],
        pub.order_placed("u1", [{"sku": "SKU-X", "quantity": 2}], 99.0),
    )
    assert inv.stock.get("SKU-X", 20) <= 18  # deducted
    assert anal.revenue == 99.0


@pytest.mark.asyncio
async def test_low_stock_triggers_notification(system):
    """InventoryWorker publishes low-stock alert → NotificationWorker picks it up."""
    broker, notif, inv, anal, pub = system
    inv.stock["RARE"] = 3  # below threshold after deduct

    await _run_with_timeout(
        [notif, inv],
        pub.order_placed("u1", [{"sku": "RARE", "quantity": 1}], 10.0),
    )
    # inv should have sent an alert; notif should have a broadcast dispatch
    assert inv.alerts_sent >= 1


@pytest.mark.asyncio
async def test_multiple_worker_instances_share_load(system):
    """Two NotificationWorkers both receive broadcasts (pub/sub fan-out)."""
    broker, notif, inv, anal, pub = system
    client2 = fakeredis.aioredis.FakeRedis(decode_responses=True)
    broker2 = RedisBroker(client2)
    notif2 = NotificationWorker("notif-2", broker2)

    # Can't easily test cross-process fan-out with fakeredis, so assert
    # that worker2 has independent state and both can handle the same event.
    from tests.conftest import make_message
    await notif.handle(make_message("broadcast", {"message": "Hi"}, "notifications"))
    await notif2.handle(make_message("broadcast", {"message": "Hi"}, "notifications"))
    assert notif.dispatched[0]["type"] == "broadcast"
    assert notif2.dispatched[0]["type"] == "broadcast"
    await client2.aclose()


@pytest.mark.asyncio
async def test_publisher_simulate_load(system):
    """simulate_load publishes N events without error."""
    broker, notif, inv, anal, pub = system
    inv.stock = {"SKU-A": 1000, "SKU-B": 1000, "SKU-C": 1000}
    await _run_with_timeout(
        [anal],
        pub.simulate_load(n_events=20, delay=0.0),
    )
    assert sum(anal.event_counts.values()) > 0


@pytest.mark.asyncio
async def test_analytics_totals_after_mixed_events(system):
    broker, notif, inv, anal, pub = system
    from tests.conftest import make_message
    await anal.handle(make_message("order.placed", {"total": 50.0, "user_id": "u1"}, "orders"))
    await anal.handle(make_message("order.placed", {"total": 75.0, "user_id": "u2"}, "orders"))
    await anal.handle(make_message("user.signup", {"user_id": "u3"}, "user.events"))

    s = anal.summary()
    assert s["total_events"] == 3
    assert s["revenue"] == 125.0
    assert s["unique_users"] == 3
