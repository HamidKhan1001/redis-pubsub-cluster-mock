"""BaseWorker — every worker inherits from this.

Workers run as independent asyncio tasks (or separate processes/containers).
Each subscribes to its channels, processes messages, and optionally
publishes results back — demonstrating horizontal fan-out.
"""
from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod

from broker.client import Message, RedisBroker

logger = logging.getLogger(__name__)


class BaseWorker(ABC):
    def __init__(self, worker_id: str, broker: RedisBroker) -> None:
        self.worker_id = worker_id
        self.broker = broker
        self.processed: int = 0
        self._running = False
        self._task: asyncio.Task | None = None

    @property
    @abstractmethod
    def channels(self) -> list[str]:
        """Channels this worker subscribes to."""

    @abstractmethod
    async def handle(self, message: Message) -> None:
        """Process a single message."""

    async def run(self) -> None:
        self._running = True
        logger.info("[%s] subscribing to %s", self.worker_id, self.channels)
        async for message in self.broker.subscribe(*self.channels):
            if not self._running:
                break
            try:
                await self.handle(message)
                self.processed += 1
            except Exception as exc:
                logger.error("[%s] error handling %s: %s", self.worker_id, message.event, exc)

    def start(self) -> asyncio.Task:
        self._task = asyncio.create_task(self.run(), name=self.worker_id)
        return self._task

    def stop(self) -> None:
        self._running = False
        if self._task:
            self._task.cancel()
