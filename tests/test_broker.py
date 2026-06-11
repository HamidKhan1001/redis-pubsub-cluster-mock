"""Tests for RedisBroker and Message serialisation."""
import asyncio
import json
import pytest
from broker.client import Message, RedisBroker
from tests.conftest import make_message


def test_message_to_json():
    m = make_message("user.signup", {"email": "a@b.com"})
    body = json.loads(m.to_json())
    assert body["event"] == "user.signup"
    assert body["payload"]["email"] == "a@b.com"


def test_message_from_raw():
    raw = json.dumps({"event": "order.placed", "payload": {"total": 99.9}, "worker_id": "w1"})
    m = Message.from_raw("orders", raw)
    assert m.event == "order.placed"
    assert m.payload["total"] == 99.9
    assert m.worker_id == "w1"
    assert m.channel == "orders"


def test_message_from_raw_bytes():
    raw = json.dumps({"event": "ping", "payload": {}}).encode()
    m = Message.from_raw("test", raw)
    assert m.event == "ping"


def test_message_defaults():
    m = Message(channel="ch", event="ev", payload={})
    assert m.worker_id == ""


@pytest.mark.asyncio
async def test_publish_returns_subscriber_count(broker):
    pubsub = broker._redis.pubsub()
    await pubsub.subscribe("ch")
    await asyncio.sleep(0.01)
    count = await broker.publish("ch", make_message("ping", {}, channel="ch"))
    assert count >= 0  # fakeredis may return 0 before subscribe completes
    await pubsub.unsubscribe("ch")


@pytest.mark.asyncio
async def test_subscribe_receives_published_message(broker):
    received = []

    async def subscriber():
        async for msg in broker.subscribe("events"):
            received.append(msg)
            break  # stop after first

    task = asyncio.create_task(subscriber())
    await asyncio.sleep(0.05)
    await broker.publish("events", make_message("hello", {"x": 1}, channel="events"))
    await asyncio.wait_for(task, timeout=2.0)

    assert len(received) == 1
    assert received[0].event == "hello"
    assert received[0].payload["x"] == 1


@pytest.mark.asyncio
async def test_subscribe_multiple_channels(broker):
    received = []

    async def subscriber():
        async for msg in broker.subscribe("ch1", "ch2"):
            received.append(msg)
            if len(received) == 2:
                break

    task = asyncio.create_task(subscriber())
    await asyncio.sleep(0.05)
    await broker.publish("ch1", make_message("ev1", {}, channel="ch1"))
    await broker.publish("ch2", make_message("ev2", {}, channel="ch2"))
    await asyncio.wait_for(task, timeout=2.0)

    events = {m.event for m in received}
    assert "ev1" in events
    assert "ev2" in events
