"""Event publisher — simulates services producing messages.

In production each of these would be a separate microservice.
Here they share the same broker for demonstration.
"""
from __future__ import annotations

import asyncio
import random
import uuid
from typing import Sequence

from broker.client import Message, RedisBroker


class EventPublisher:
    def __init__(self, broker: RedisBroker, publisher_id: str = "gateway") -> None:
        self.broker = broker
        self.publisher_id = publisher_id

    async def user_signup(self, email: str, user_id: str | None = None) -> int:
        uid = user_id or str(uuid.uuid4())
        return await self.broker.publish("user.events", Message(
            channel="user.events", event="user.signup",
            payload={"user_id": uid, "email": email},
            worker_id=self.publisher_id,
        ))

    async def order_placed(self, user_id: str, items: list[dict], total: float) -> int:
        order_id = str(uuid.uuid4())[:8]
        receivers = await self.broker.publish("orders", Message(
            channel="orders", event="order.placed",
            payload={"order_id": order_id, "user_id": user_id, "items": items, "total": total},
            worker_id=self.publisher_id,
        ))
        # Also publish shipping notification
        await self.broker.publish("notifications", Message(
            channel="notifications", event="order.shipped",
            payload={"order_id": order_id, "user_id": user_id},
            worker_id=self.publisher_id,
        ))
        return receivers

    async def broadcast(self, message: str) -> int:
        return await self.broker.publish("notifications", Message(
            channel="notifications", event="broadcast",
            payload={"message": message},
            worker_id=self.publisher_id,
        ))

    async def set_inventory(self, sku: str, quantity: int) -> int:
        return await self.broker.publish("inventory", Message(
            channel="inventory", event="inventory.set",
            payload={"sku": sku, "quantity": quantity},
            worker_id=self.publisher_id,
        ))

    async def simulate_load(
        self,
        n_events: int = 100,
        skus: Sequence[str] = ("SKU-A", "SKU-B", "SKU-C"),
        delay: float = 0.001,
    ) -> int:
        """Publish N random events — used for load/integration testing."""
        published = 0
        for i in range(n_events):
            user_id = f"user_{i % 20}"
            event_type = random.choice(["signup", "order", "broadcast"])

            if event_type == "signup":
                await self.user_signup(f"{user_id}@example.com", user_id)
            elif event_type == "order":
                sku = random.choice(skus)
                await self.order_placed(
                    user_id,
                    [{"sku": sku, "quantity": random.randint(1, 3)}],
                    round(random.uniform(10, 500), 2),
                )
            else:
                await self.broadcast(f"System alert #{i}")

            published += 1
            if delay:
                await asyncio.sleep(delay)

        return published
