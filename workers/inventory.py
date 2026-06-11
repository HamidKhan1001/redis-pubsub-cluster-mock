"""InventoryWorker — maintains in-memory stock levels from order events.

Subscribes to: orders, inventory
Publishes back to: notifications (low-stock alert)

This worker demonstrates inter-worker communication:
  OrderService publishes → InventoryWorker deducts stock
  → if stock < threshold → publishes low-stock alert → NotificationWorker
"""
from __future__ import annotations

import asyncio
import logging

from broker.client import Message, RedisBroker
from workers.base import BaseWorker

logger = logging.getLogger(__name__)

LOW_STOCK_THRESHOLD = 5


class InventoryWorker(BaseWorker):
    channels = ["orders", "inventory"]

    def __init__(self, worker_id: str, broker: RedisBroker) -> None:
        super().__init__(worker_id, broker)
        self.stock: dict[str, int] = {}
        self.alerts_sent: int = 0

    async def handle(self, message: Message) -> None:
        await asyncio.sleep(0.001)

        match message.event:
            case "order.placed":
                await self._deduct_stock(message)
            case "inventory.restock":
                await self._restock(message)
            case "inventory.set":
                sku = message.payload.get("sku", "")
                qty = int(message.payload.get("quantity", 0))
                self.stock[sku] = qty
                logger.info("[%s] stock set %s=%d", self.worker_id, sku, qty)
            case _:
                logger.debug("[%s] unhandled: %s", self.worker_id, message.event)

    async def _deduct_stock(self, message: Message) -> None:
        items = message.payload.get("items", [])
        for item in items:
            sku = item.get("sku", "")
            qty = int(item.get("quantity", 1))
            self.stock[sku] = max(0, self.stock.get(sku, 0) - qty)
            logger.info("[%s] deducted %d of %s → %d remaining",
                        self.worker_id, qty, sku, self.stock[sku])
            if self.stock[sku] < LOW_STOCK_THRESHOLD:
                await self._alert_low_stock(sku)

    async def _restock(self, message: Message) -> None:
        sku = message.payload.get("sku", "")
        qty = int(message.payload.get("quantity", 0))
        self.stock[sku] = self.stock.get(sku, 0) + qty
        logger.info("[%s] restocked %s +%d → %d", self.worker_id, sku, qty, self.stock[sku])

    async def _alert_low_stock(self, sku: str) -> None:
        alert = Message(
            channel="notifications",
            event="broadcast",
            payload={"message": f"Low stock alert: {sku} has {self.stock[sku]} units left"},
            worker_id=self.worker_id,
        )
        await self.broker.publish("notifications", alert)
        self.alerts_sent += 1
        logger.warning("[%s] low-stock alert sent for %s", self.worker_id, sku)
