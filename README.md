# CloudCommX Backend

A distributed supply chain and warehouse management backend written in Go. The system is split across two independently deployable processes that communicate through a shared PostgreSQL database.

---

## Architecture

```
┌──────────────────────────────┐     shared PostgreSQL      ┌──────────────────────────────┐
│         System 1             │ ◄────────────────────────► │         System 2             │
│   Order Management           │                            │   Shipment & Tracking        │
│   Warehouse                  │                            │   Analytics                  │
│   Port: 8081                 │                            │   Port: 8082                 │
│   Owns the database          │                            │   Connects remotely to DB    │
└──────────────────────────────┘                            └──────────────────────────────┘
```

Both systems are stateless processes. All shared state lives in PostgreSQL. System 2 on a remote machine simply points `DATABASE_URL` at System 1's Postgres instance.

---

## Nodes

| Node                | System   | Responsibilities                                     |
| ------------------- | -------- | ---------------------------------------------------- |
| Order Management    | System 1 | Create and list orders, trigger stock checks         |
| Warehouse           | System 1 | Manage stock, handle crash simulation, reserve stock |
| Shipment & Tracking | System 2 | Dispatch shipments, track status, delivery           |
| Analytics           | System 2 | Metrics, RPC vs MOC comparison, load testing         |

---

## Communication Patterns

The backend demonstrates two fundamentally different distributed communication patterns: **RPC** and **MOC (Message-Oriented Communication)**.

### RPC — Remote Procedure Call (Synchronous)

RPC is used when a node needs an immediate answer before it can continue. The caller blocks until the callee responds or times out.

**Where it is used:**

| Caller              | Callee    | RPC Method        | Why                                                              |
| ------------------- | --------- | ----------------- | ---------------------------------------------------------------- |
| Order Management    | Warehouse | `CheckStock`      | Order cannot be created without confirming stock exists          |
| Shipment & Tracking | Warehouse | `ApproveShipment` | Shipment cannot be dispatched without stock being deducted first |
| Analytics           | Store     | `GetMetricsRPC`   | Dashboard needs current numbers, not eventual data               |

**How it works:**

`POST /api/orders` → Order handler calls `rpc.CheckStock()` → execution blocks → simulated network latency (30ms base + up to 50ms jitter) is injected → warehouse stock is checked → response returns → order is saved → handler continues.

If the Warehouse node is in a crashed state, `CheckStock` and `ApproveShipment` both return an immediate error (`RPC timeout: target node unavailable`). The caller gets a `503` and the flow stops. This is **strong consistency** — the system refuses to proceed with bad data.

**Key properties:**

- Blocking — the HTTP request waits for the full RPC round trip
- Fails fast — if the target node is down, the caller errors immediately
- Latency is visible — every RPC records its latency in the event log and feeds the analytics comparison endpoint
- Simulates gRPC-style call patterns without requiring a real network socket

---

### MOC — Message-Oriented Communication (Asynchronous)

MOC is used when a node needs to notify others about something that happened, without waiting for them to process it. The producer publishes and moves on immediately.

**Where it is used:**

| Producer            | Event                | Consumers                                           |
| ------------------- | -------------------- | --------------------------------------------------- |
| Order Management    | `OrderCreated`       | Warehouse (reserve stock), Analytics (count orders) |
| Warehouse           | `StockUpdated`       | Analytics (update stock metrics)                    |
| Shipment & Tracking | `ShipmentDispatched` | Analytics (log shipment)                            |
| Shipment & Tracking | `DeliveryCompleted`  | Analytics (record delivery)                         |

**How it works:**

After `POST /api/orders` completes the RPC stock check and saves the order, it calls `eventbus.Global().Publish(EventOrderCreated, payload)`. This drops a message onto a buffered channel (capacity 500) and returns immediately — the HTTP response goes back to the client without waiting for any downstream processing.

A background goroutine (`dispatch`) reads from the channel, finds all subscribers for that event type, and calls each handler. If a handler fails, it retries up to 3 times with exponential backoff (200ms, 400ms, 600ms). If all retries fail, the message moves to a **Dead-Letter Queue (DLQ)** for inspection.

**Key properties:**

- Non-blocking — the publisher does not wait for consumers
- Retry logic — up to 3 retries with backoff before a message is dead-lettered
- DLQ — failed messages are preserved, not silently dropped
- Eventual consistency — `EventualConsistency: true` on a shipment dispatch adds an artificial 1.5s delay to demonstrate the difference between strong and eventual consistency
- Queue depth is tracked and included in metrics

---

## RPC vs MOC — When to Use Which

|                  | RPC                            | MOC                              |
| ---------------- | ------------------------------ | -------------------------------- |
| Consistency      | Strong — all-or-nothing        | Eventual — consumers catch up    |
| Caller behaviour | Blocks and waits               | Fire and forget                  |
| Target node down | Immediate error to caller      | Message queued, retried later    |
| Latency          | Higher (network round trip)    | Lower (publish is instant)       |
| Use case         | Stock check, shipment approval | Notifications, analytics updates |

The `GET /api/analytics/comparison` endpoint returns live measurements of both patterns — average latency, call counts, error rates — so you can observe the difference while the system is running.

---

## Project Structure

```
cmd/
  api/          single-process dev mode (all 4 nodes, port 8080)
  system1/      System 1 entrypoint (Order + Warehouse, port 8081)
  system2/      System 2 entrypoint (Shipment + Analytics, port 8082)

internal/
  db/           PostgreSQL connection and schema migration
  store/        all data access (orders, stock, shipments, metrics)
  eventbus/     MOC event bus (publish, subscribe, retry, DLQ)
  rpc/          RPC layer (CheckStock, ApproveShipment, GetMetricsRPC)
  httpapi/      HTTP routing (NewSystem1Router, NewSystem2Router, NewRouter)
  nodes/
    order/      Order Management handlers
    warehouse/  Warehouse handlers + event subscribers
    shipment/   Shipment handlers + event subscribers
    analytics/  Analytics handlers + event subscribers
```

---

## Database

Single shared PostgreSQL instance owned by Machine 1. Tables created automatically on startup via `db.Migrate()`.

| Table               | Used by                      |
| ------------------- | ---------------------------- |
| `orders`            | Order Management             |
| `stock`             | Warehouse                    |
| `shipments`         | Shipment & Tracking          |
| `warehouse_state`   | Warehouse (crash simulation) |
| `event_log`         | RPC and MOC event history    |
| `load_test_results` | Analytics load test runs     |

---

## Running

**Machine 1 (this machine — Order + Warehouse + PostgreSQL):**

```bash
DATABASE_URL="postgres://raam@localhost:5432/cloudcommx?sslmode=disable" go run ./cmd/system1/
```

**Machine 2 (Shipment + Analytics, connects to Machine 1's DB):**

```bash
DATABASE_URL="postgres://raam@<machine1-ip>:5432/cloudcommx?sslmode=disable" go run ./cmd/system2/
```

**Local dev (all nodes, single process):**

```bash
DATABASE_URL="postgres://raam@localhost:5432/cloudcommx?sslmode=disable" go run ./cmd/api/
```

---

## API Endpoints

**System 1 — port 8081**

| Method | Path                     | Description                                 |
| ------ | ------------------------ | ------------------------------------------- |
| POST   | `/api/orders`            | Create order (triggers RPC stock check)     |
| GET    | `/api/orders`            | List all orders                             |
| GET    | `/api/orders/{id}`       | Get single order                            |
| GET    | `/api/warehouse/stock`   | Get current stock levels                    |
| POST   | `/api/warehouse/stock`   | Update stock (publishes StockUpdated event) |
| GET    | `/api/warehouse/status`  | Warehouse online/offline status             |
| POST   | `/api/warehouse/crash`   | Simulate warehouse node crash               |
| POST   | `/api/warehouse/recover` | Recover crashed warehouse                   |

**System 2 — port 8082**

| Method | Path                          | Description                                        |
| ------ | ----------------------------- | -------------------------------------------------- |
| POST   | `/api/shipments`              | Dispatch shipment (triggers RPC approval)          |
| GET    | `/api/shipments`              | List all shipments                                 |
| GET    | `/api/shipments/{id}`         | Track shipment                                     |
| POST   | `/api/shipments/{id}/deliver` | Mark delivered (publishes DeliveryCompleted event) |
| GET    | `/api/analytics/metrics`      | System-wide metrics snapshot                       |
| GET    | `/api/analytics/comparison`   | Live RPC vs MOC comparison data                    |
| POST   | `/api/analytics/loadtest`     | Run load test                                      |
