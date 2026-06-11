"""FastAPI gateway — HTTP API that publishes events and streams SSE.

POST /events/signup         → publishes user.signup to Redis
POST /events/order          → publishes order.placed to Redis
GET  /stream                → SSE stream (subscribe to notifications channel)
GET  /health                → liveness
"""
from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from broker.client import Message, RedisBroker
from simulator.publisher import EventPublisher

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")

broker: RedisBroker | None = None
publisher: EventPublisher | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global broker, publisher
    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    broker = RedisBroker(client)
    publisher = EventPublisher(broker, publisher_id="gateway")
    yield
    await broker.close()


app = FastAPI(title="Redis Pub/Sub Gateway", lifespan=lifespan)


class SignupRequest(BaseModel):
    email: str
    user_id: str | None = None


class OrderRequest(BaseModel):
    user_id: str
    items: list[dict]
    total: float


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/events/signup", status_code=202)
async def signup(req: SignupRequest):
    receivers = await publisher.user_signup(req.email, req.user_id)
    return {"published": True, "receivers": receivers}


@app.post("/events/order", status_code=202)
async def order(req: OrderRequest):
    receivers = await publisher.order_placed(req.user_id, req.items, req.total)
    return {"published": True, "receivers": receivers}


@app.post("/events/broadcast", status_code=202)
async def broadcast(body: dict):
    receivers = await publisher.broadcast(body.get("message", ""))
    return {"published": True, "receivers": receivers}


@app.get("/stream")
async def stream(request: Request):
    """Server-Sent Events — forwards Redis notifications channel to browser."""
    async def event_generator() -> AsyncIterator[str]:
        async for message in broker.subscribe("notifications"):
            if await request.is_disconnected():
                break
            data = json.dumps({"event": message.event, "payload": message.payload})
            yield f"data: {data}\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")
