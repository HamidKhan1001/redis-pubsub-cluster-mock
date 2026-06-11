"""Shared fixtures using fakeredis — no live Redis needed."""
import asyncio
import pytest
import pytest_asyncio
import fakeredis.aioredis

from broker.client import RedisBroker, Message


@pytest_asyncio.fixture()
async def redis_client():
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    yield client
    await client.aclose()


@pytest_asyncio.fixture()
async def broker(redis_client):
    return RedisBroker(redis_client)


def make_message(event: str, payload: dict, channel: str = "test", worker_id: str = "test-pub") -> Message:
    return Message(channel=channel, event=event, payload=payload, worker_id=worker_id)
