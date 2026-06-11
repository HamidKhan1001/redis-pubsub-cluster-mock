"""Redis Pub/Sub broker abstraction.

Wraps aioredis (or fakeredis in tests) behind a clean async interface.
All workers and the gateway use this — the underlying Redis client is
injected, making the system fully testable without a live Redis instance.
"""
from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable

logger = logging.getLogger(__name__)

MessageHandler = Callable[[str, dict[str, Any]], asyncio.coroutines]


@dataclass
class Message:
    channel: str
    event: str
    payload: dict[str, Any]
    worker_id: str = ""

    def to_json(self) -> str:
        return json.dumps({
            "event": self.event,
            "payload": self.payload,
            "worker_id": self.worker_id,
        })

    @classmethod
    def from_raw(cls, channel: str, data: str | bytes) -> "Message":
        if isinstance(data, bytes):
            data = data.decode()
        body = json.loads(data)
        return cls(
            channel=channel,
            event=body.get("event", "unknown"),
            payload=body.get("payload", {}),
            worker_id=body.get("worker_id", ""),
        )


class RedisBroker:
    """Async pub/sub broker backed by a redis.asyncio client."""

    def __init__(self, redis_client) -> None:
        self._redis = redis_client

    async def publish(self, channel: str, message: Message) -> int:
        """Publish a message. Returns number of subscribers that received it."""
        receivers = await self._redis.publish(channel, message.to_json())
        logger.debug("published %s → %s (%d receivers)", message.event, channel, receivers)
        return receivers

    async def subscribe(self, *channels: str) -> AsyncIterator[Message]:
        """Async-iterate over messages arriving on any of the given channels."""
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(*channels)
        try:
            async for raw in pubsub.listen():
                if raw["type"] != "message":
                    continue
                channel = raw["channel"]
                if isinstance(channel, bytes):
                    channel = channel.decode()
                try:
                    yield Message.from_raw(channel, raw["data"])
                except (json.JSONDecodeError, KeyError) as exc:
                    logger.warning("malformed message on %s: %s", channel, exc)
        finally:
            await pubsub.unsubscribe(*channels)

    async def close(self) -> None:
        await self._redis.aclose()
