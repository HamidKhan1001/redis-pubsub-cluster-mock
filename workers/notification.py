"""NotificationWorker — processes user-facing notification events.

Subscribes to: notifications, user.events
Simulates: email dispatch, push notification, in-app alert
"""
from __future__ import annotations

import asyncio
import logging

from broker.client import Message, RedisBroker
from workers.base import BaseWorker

logger = logging.getLogger(__name__)

NOTIFICATION_CHANNELS = ["notifications", "user.events"]


class NotificationWorker(BaseWorker):
    channels = NOTIFICATION_CHANNELS

    def __init__(self, worker_id: str, broker: RedisBroker) -> None:
        super().__init__(worker_id, broker)
        self.dispatched: list[dict] = []

    async def handle(self, message: Message) -> None:
        await asyncio.sleep(0.001)  # simulate I/O

        match message.event:
            case "user.signup":
                await self._send_welcome(message)
            case "user.password_reset":
                await self._send_password_reset(message)
            case "order.shipped":
                await self._send_shipping_notification(message)
            case "broadcast":
                await self._send_broadcast(message)
            case _:
                logger.debug("[%s] unhandled event: %s", self.worker_id, message.event)
                return

    async def _send_welcome(self, message: Message) -> None:
        record = {
            "type": "email",
            "to": message.payload.get("email"),
            "subject": "Welcome!",
            "worker": self.worker_id,
        }
        self.dispatched.append(record)
        logger.info("[%s] welcome email → %s", self.worker_id, record["to"])

    async def _send_password_reset(self, message: Message) -> None:
        record = {
            "type": "email",
            "to": message.payload.get("email"),
            "subject": "Password reset",
            "worker": self.worker_id,
        }
        self.dispatched.append(record)

    async def _send_shipping_notification(self, message: Message) -> None:
        record = {
            "type": "push",
            "user_id": message.payload.get("user_id"),
            "body": f"Your order {message.payload.get('order_id')} shipped!",
            "worker": self.worker_id,
        }
        self.dispatched.append(record)

    async def _send_broadcast(self, message: Message) -> None:
        record = {
            "type": "broadcast",
            "body": message.payload.get("message"),
            "worker": self.worker_id,
        }
        self.dispatched.append(record)
