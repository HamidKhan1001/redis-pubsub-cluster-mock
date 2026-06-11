"""Standalone worker entrypoint: python -m workers.runner <type> <id>"""
import asyncio, os, sys
import redis.asyncio as aioredis
from broker.client import RedisBroker
from workers.notification import NotificationWorker
from workers.inventory import InventoryWorker
from workers.analytics import AnalyticsWorker

WORKERS = {"notification": NotificationWorker, "inventory": InventoryWorker, "analytics": AnalyticsWorker}

async def main(worker_type: str, worker_id: str):
    client = aioredis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379"), decode_responses=True)
    broker = RedisBroker(client)
    worker = WORKERS[worker_type](worker_id, broker)
    print(f"[{worker_id}] starting {worker_type} worker")
    await worker.run()

if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], sys.argv[2]))
