"""AnalyticsWorker — consumes all events for real-time counters.

Subscribes to: analytics, orders, user.events, notifications
Aggregates: event counts, unique users, revenue

Demonstrates fan-out: the same order event is consumed independently
by both InventoryWorker and AnalyticsWorker with zero coupling.
"""
from __future__ import annotations

import asyncio
import logging
from collections import defaultdict

from broker.client import Message, RedisBroker
from workers.base import BaseWorker

logger = logging.getLogger(__name__)


class AnalyticsWorker(BaseWorker):
    channels = ["analytics", "orders", "user.events"]

    def __init__(self, worker_id: str, broker: RedisBroker) -> None:
        super().__init__(worker_id, broker)
        self.event_counts: dict[str, int] = defaultdict(int)
        self.revenue: float = 0.0
        self.unique_users: set[str] = set()

    async def handle(self, message: Message) -> None:
        await asyncio.sleep(0)
        self.event_counts[message.event] += 1

        match message.event:
            case "order.placed":
                total = float(message.payload.get("total", 0))
                user_id = str(message.payload.get("user_id", ""))
                self.revenue += total
                if user_id:
                    self.unique_users.add(user_id)
            case "user.signup":
                user_id = str(message.payload.get("user_id", ""))
                if user_id:
                    self.unique_users.add(user_id)

        logger.debug("[%s] tracked %s (total events: %d)",
                     self.worker_id, message.event, sum(self.event_counts.values()))

    def summary(self) -> dict:
        return {
            "worker_id": self.worker_id,
            "total_events": sum(self.event_counts.values()),
            "event_breakdown": dict(self.event_counts),
            "revenue": round(self.revenue, 2),
            "unique_users": len(self.unique_users),
        }
