# redis-pubsub-cluster-mock

Microservice system demonstrating horizontal scaling via Redis Pub/Sub. Independent workers consume events concurrently with zero coupling — the same order event fans out to Inventory, Analytics, and Notification workers simultaneously.

## Architecture

```
                    ┌─────────────────────────────────────────┐
HTTP Client ──────▶ │  FastAPI Gateway  :8000                 │
                    │  POST /events/signup                    │
                    │  POST /events/order                     │
                    │  GET  /stream  (SSE)                    │
                    └──────────────┬──────────────────────────┘
                                   │ publish
                             ┌─────▼──────┐
                             │   Redis    │
                             │  Pub/Sub   │
                             └──┬──┬──┬───┘
                fan-out         │  │  │
          ┌─────────────────────┘  │  └──────────────────────┐
          ▼                        ▼                          ▼
  ┌───────────────┐    ┌──────────────────┐    ┌─────────────────────┐
  │ Notification  │    │  Inventory       │    │  Analytics          │
  │ Worker ×N     │    │  Worker          │    │  Worker             │
  │               │    │                  │    │                     │
  │ - welcome     │    │ - deduct stock   │    │ - count events      │
  │ - shipping    │    │ - restock        │    │ - track revenue     │
  │ - broadcast   │    │ - low-stock →    │    │ - unique users      │
  └───────────────┘    │   publish alert  │    └─────────────────────┘
                       └──────────────────┘
```

**Fan-out**: `order.placed` is received independently by InventoryWorker *and* AnalyticsWorker with no coordination.

**Inter-worker messaging**: InventoryWorker publishes low-stock alerts back to `notifications` → NotificationWorker picks them up.

**Horizontal scaling**: Spin up N NotificationWorker instances — Redis delivers each message to all subscribers.

## Quick start

```bash
docker compose up --scale worker-notification-1=3
```

This starts Redis + Gateway + 3 Notification workers + Inventory + Analytics.

## Publish events

```bash
# User signup
curl -X POST http://localhost:8000/events/signup \
  -H 'Content-Type: application/json' \
  -d '{"email": "alice@example.com"}'

# Place order (fans out to inventory + analytics)
curl -X POST http://localhost:8000/events/order \
  -H 'Content-Type: application/json' \
  -d '{"user_id": "u1", "items": [{"sku": "SKU-A", "quantity": 2}], "total": 99.0}'

# SSE stream (open in browser or curl)
curl http://localhost:8000/stream
```

## Channels

| Channel | Published by | Consumed by |
|---------|-------------|-------------|
| `user.events` | Gateway | Notification, Analytics |
| `orders` | Gateway | Inventory, Analytics |
| `notifications` | Gateway, InventoryWorker | Notification |
| `inventory` | Gateway | Inventory |

## Running tests (no Redis needed)

```bash
pip install -r requirements.txt
pytest tests/ -v   # uses fakeredis
```
