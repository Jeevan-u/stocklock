# StockLock — Concurrency-Safe Flash-Sale & Order Engine

[![CI](https://github.com/Jeevan-u/stocklock/actions/workflows/ci.yml/badge.svg)](https://github.com/Jeevan-u/stocklock/actions/workflows/ci.yml)

A flash-sale order engine built to **never oversell inventory** and to make **client retries 100% idempotent** under heavy concurrency. Built with **FastAPI, PostgreSQL 16, SQLAlchemy 2.0, Alembic, Docker Compose, and Pytest**, with four pluggable concurrency-control strategies benchmarked head-to-head over real HTTP.

## Measured Results

Measured locally on the full Docker Compose stack (4 Uvicorn workers + PostgreSQL 16, closed-loop HTTP load generator with persistent keep-alive connections). Full methodology, raw JSON log, and reproduction commands: [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).

### 1. Strategy Showdown — 100 units in stock, 1,000 concurrent HTTP buyers (concurrency=100)

| Strategy | Confirmed orders in DB | Units sold above stock | Final `stock` | Throughput | p50 / p95 / p99 (ms) |
|---|---:|---:|---:|---:|---|
| `naive` (unsafe baseline) | **1,000** | **900 oversold** (10× stock) | **76** (976 lost decrements) | 420.9 req/s | 183.63 / 590.84 / 883.81 |
| **`atomic` (default)** | **100** | **0** | **0** | **1,156.4 req/s** | 55.33 / 255.72 / 606.35 |
| `pessimistic` | **100** | **0** | **0** | **906.0 req/s** | 94.20 / 207.21 / 254.58 |
| `optimistic` | **100** | **0** | **0** | **705.2 req/s** | 63.92 / 658.52 / 932.57 |

- **`naive` oversold by 900 units while `stock` still showed 76** — 1,000 paid orders existed in `orders` for 100 units of inventory because unguarded read-modify-write caused **976 lost decrements**. (`naive` has a disclosed `NAIVE_RACE_WINDOW_MS=5.0` handler-work simulation; safe strategies have no artificial delay.)
- **`atomic` is the best default here:** 1.28× higher throughput than pessimistic locking (+27.6%) and 41% lower p50 latency, in **one SQL round-trip**. `pessimistic` produced the tightest p99 tail (254.58 ms); `optimistic` suffered retry amplification on a single hot SKU (p95 658.52 ms) while still achieving **zero oversells and zero 503 retry-exhaustions**.

### 2. Idempotency Under Retry Storms (verified directly in PostgreSQL)

- **Shared-key storm:** **500 simultaneous HTTP requests with ONE `Idempotency-Key`** → `{"201": 1, "200": 499}` (all 499 `200`s carry `Idempotent-Replay: true`), **1 distinct order ID returned to all callers**, **1 row in `orders`**, stock **99/100**. Sustained **2,114.4 req/s** because replays never lock the hot product row.
- **Realistic buyer retry storm:** **200 buyers × 5 simultaneous retries each** (1,000 HTTP requests, `stock=100`, concurrency=100) → **`{"201": 100, "200": 400, "409": 500}`**, **100 orders in DB**, **stock = 0**, **0 oversold**, and **max 1 distinct order per buyer** across all 200 buyers. Throughput **1,008.6 req/s**.
- **Single-hot-SKU throughput:** **10,000 HTTP requests** at concurrency=100 on a product with `stock=1,000` → `{"201": 1,000, "409": 9,000}`, `stock=0`, **0 oversold**, **1,320.0 req/s** sustained (p50/p95/p99 **65.50 / 161.04 / 349.54 ms**).

### 3. Test Suite

**17 automated tests** (~2.8 s) running against an isolated `stocklock_test` PostgreSQL database created and migrated via Alembic, including 48-thread races, mixed-strategy races, a **15-round × 64-thread last-unit same-key race**, and 20-thread concurrent cancel races.

## Architecture

```mermaid
flowchart LR
    Client[Clients / Buyers] -->|"POST /api/v1/orders<br/>Idempotency-Key header<br/>?strategy=atomic"| API[FastAPI API<br/>N Uvicorn workers]
    Client -->|"POST /api/v1/orders/id/cancel"| API

    subgraph Engine[Order Engine - per-request short-lived Sessions]
        L1[Layer 1: Non-locking SELECT<br/>by idempotency_key]
        S1[Strategy: atomic UPDATE<br/>WHERE stock >= qty]
        S2[Strategy: SELECT ... FOR UPDATE<br/>then UPDATE]
        S3[Strategy: version CAS UPDATE<br/>+ jittered backoff retries]
        L2[Layer 2: Unique index on<br/>idempotency_key + IntegrityError replay]
        L3[Layer 3: Out-of-stock branch<br/>re-checks key for last-unit race]
    end

    API --> Engine
    Engine <-->|1 ACID transaction:<br/>stock UPDATE + order INSERT| PG[(PostgreSQL 16<br/>Source of truth)]
```

## Concurrency Control Strategies (Pluggable via `?strategy=`)

Switch strategies on `POST /api/v1/orders?strategy=...` at runtime to compare behavior on the same workload:

| Strategy | Mechanism | Pros | Cons | When to use |
|---|---|---|---|---|
| **`atomic`** (default) | `UPDATE products SET stock = stock - :q, version = version + 1 WHERE id = :id AND stock >= :q RETURNING price_cents` | Single round-trip; Postgres row lock held only during UPDATE; no read-before-write race; highest throughput here (1,156.4 req/s) | Under extreme single-row contention, waiting UPDATEs serialize on the tuple lock (tail latency from lock queue) | **Default choice** for most inventory/flash-sale order paths |
| **`pessimistic`** | `SELECT ... FOR UPDATE` row lock → check `stock` in Python → `UPDATE` | Predictable serialization; tightest p99 tail in test (254.58 ms); simple to extend when transaction needs to lock *multiple* rows before deciding | Two round-trips before commit; lock held across Python logic; deadlocks possible if locking multiple rows in inconsistent order | Multi-item carts, operations needing to read related rows before writing |
| **`optimistic`** | Unlocked read of `(stock, version)` → `UPDATE ... WHERE id = :id AND version = :seen_version` → retry with jittered exponential backoff on `rowcount == 0` | No DB row locks held while client/code thinks; great when conflicts are rare | Retry amplification under high contention on one hot row (p95 rose to 658.52 ms here); needs bounded retries (`503 + Retry-After` on exhaustion) | Low-contention SKUs, catalog/profile edits, high read-to-write ratio |
| **`naive`** (demo only) | `SELECT` → simulated handler window → unguarded `UPDATE stock = stale_value - q` | Nothing (educational control group) | **Oversells and loses updates** (1,000 orders on 100 stock; `stock` stuck at 76) | **Never in production** — included to prove our tests really race and to benchmark the failure mode |

**Why `version` is bumped by all three safe strategies (and by cancellation):** because `version` increments on *every* stock mutation, `atomic`, `pessimistic`, `optimistic`, and `cancel_order` can run **concurrently against the same product** without optimistic transactions missing intervening writes. Verified by `test_mixed_safe_strategies_concurrently_never_oversell`.

## Deep Dive: The Three Hard Correctness Problems Solved

### 1. Idempotency Keys — Three Layers (and the Last-Unit Race Bug Our Tests Caught)

A naive implementation checks `stock` first and inserts an order with a unique `Idempotency-Key` afterward. That fails in two real ways — both reproduced and fixed here:

1. **Sequential retry after buying the last unit:** Buyer A buys the last unit (`stock` becomes `0`). Their network times out and the client retries with the same `Idempotency-Key`. Checking stock first returns `409 Out of Stock` — telling a customer who *paid* that their order failed!
2. **Concurrent same-key storm on the last unit:** 64 threads fire simultaneously with the *same* key. One winner decrements `stock` `1 → 0` and commits. The 63 losers wake up from the row lock (or EvalPlanQual re-check), see `stock = 0`, and would wrongly return `409` — even though **their own request** succeeded!

**The three-layer fix (`app/orders.py`):**
- **Layer 1 — Non-locking pre-check:** `SELECT` by `idempotency_key` at the start of `place_order` on its own short session. If found, verify the SHA-256 `request_hash` of `(product_id, quantity, customer_id)` matches and return the stored order with `replayed=True` — *before touching or locking the hot product row*. Retries on sold-out flash items stay cheap and never create dead tuples or WAL writes.
- **Layer 2 — Unique index + transaction rollback:** `uq_orders_idempotency_key` is a unique index on `orders.idempotency_key`. Stock decrement (`UPDATE products`) and `INSERT INTO orders` run in the **same transaction**, so a `UniqueViolation` on `idempotency_key` **rolls back the stock decrement too**. In `except IntegrityError`, we check `exc.orig.diag.constraint_name == "uq_orders_idempotency_key"` (so unrelated integrity errors are never swallowed), `rollback()`, re-select the committed winner's row, and return it. Concurrent duplicate inserts in Postgres block on the unique index until the in-flight transaction commits or rolls back — giving natural serialization per key.
- **Layer 3 — Out-of-stock recheck:** whenever a strategy is about to raise `InsufficientStockError` (0 rows updated in `atomic`, `stock < quantity` under `FOR UPDATE` in `pessimistic`, `stock < quantity` in `optimistic`), it re-queries `_fetch_existing_by_key` first. If the key just committed on a concurrent request, it replays that order instead of returning a false `409`.

**Payload mismatch protection:** reusing an existing `Idempotency-Key` with a *different* `product_id`, `quantity`, or `customer_id` raises `IdempotencyConflictError` → **HTTP 409** (never silently return someone else's or an unrelated order).

**HTTP contract for replays:** first-time creation returns `201 Created` with `Idempotent-Replay: false`; a replay returns `200 OK` with `Idempotent-Replay: true` and the original order body (`id`, `order_number`, etc.).

### 2. Concurrent Cancellation — Restocking Exactly Once

`POST /api/v1/orders/{id}/cancel` locks the **order row** with `SELECT ... FOR UPDATE`:
- First transaction to lock it sees `status = 'CONFIRMED'`, increments `products.stock` (and `version`) by `order.quantity` and marks `status = 'CANCELLED'`, `cancelled_at = now()` in **one commit**.
- Concurrent cancel requests block on the order's row lock; when they wake up, Postgres re-reads the updated row version, they see `status = 'CANCELLED'`, and return immediately without touching stock.
- Response includes `Already-Cancelled: true|false` and always returns HTTP `200` for an existing order (idempotent cancel).
- Verified by `test_concurrent_cancel_restock_exactly_once`: 20 threads cancel at once → `newly_cancelled_count == 1` and stock returns to exactly its original value.

### 3. Why There Is Intentionally No `CHECK (stock >= 0)` on `products.stock`

Non-negativity is enforced by the **safe strategies' SQL predicates** (`WHERE stock >= quantity`) and row locks — not hidden by a database constraint. Leaving `stock` unconstrained lets the `naive` strategy expose real failure modes (lost updates, negative stock under other schedules, and accounting mismatch `stock + SUM(orders.quantity) != initial_stock`) instead of crashing with an obscure `CheckViolation` that obscures *why* read-modify-write broke.

### 4. Production Multi-Worker Bugs Found & Fixed During Load Testing

Real stress tests caught two infrastructure bugs that never appear in single-process unit tests:
1. **Multi-worker startup seed race:** with 4 Uvicorn workers, all 4 ran a `SELECT count(*) == 0 → INSERT` demo seed concurrently in `lifespan`. Three workers crashed on `UniqueViolation` on `ix_products_sku`, and Uvicorn's master process shut down the **entire API container mid-benchmark**. Fixed two ways:
   - Seed is now an atomic PostgreSQL `INSERT ... ON CONFLICT (sku) DO NOTHING` (safe for any number of concurrent processes/replicas), and also runs once in the container `CMD` before `exec uvicorn` so workers don't even race on first boot.
2. **Database connection pool oversubscription:** initial config had `pool_size=40, max_overflow=40` *per process* → 4 workers could open **320 connections** against Postgres's default `max_connections=100`, causing socket resets under load. Fixed by right-sizing to `db_pool_size=10`, `db_max_overflow=10` per worker (max **80** DB connections, safely below `max_connections=150` configured in Compose), and adding a global `SQLAlchemyError` handler returning **HTTP `503` + `Retry-After: 1`** rather than dropping TCP sockets.

## API Reference

| Method | Path | Description | Status Codes |
|---|---|---|---|
| `GET` | `/health` | Liveness check | `200` |
| `POST` | `/api/v1/products` | Create product (`sku`, `name`, `price_cents`, `stock`) | `201`, `409` (duplicate SKU), `422` |
| `GET` | `/api/v1/products` | List products | `200` |
| `GET` | `/api/v1/products/{id}` | Get product (including live `stock` and `version`) | `200`, `404` |
| `POST` | `/api/v1/orders?strategy=atomic\|pessimistic\|optimistic\|naive` | Place order. Optional header `Idempotency-Key` (auto-generated UUID if omitted). | `201` (created), `200` (idempotent replay), `404` (product missing), `409` (insufficient stock OR key reused with different payload), `503` (optimistic retries exhausted / transient DB busy — with `Retry-After: 1`) |
| `GET` | `/api/v1/orders?product_id=&limit=` | List orders (newest first, `limit` 1–1000) | `200` |
| `GET` | `/api/v1/orders/{id}` | Get order | `200`, `404` |
| `POST` | `/api/v1/orders/{id}/cancel` | Idempotent cancel; restores stock at most once | `200` (header `Already-Cancelled: true/false`), `404` |

Interactive Swagger UI: **`http://localhost:8001/docs`**

## Quick Start (Docker Compose)

Ports are pre-configured to avoid clashing with other local projects: **PostgreSQL on `localhost:5433`**, **API on `http://localhost:8001`**.

```bash
git clone https://github.com/Jeevan-u/stocklock.git
cd stocklock
docker compose up --build -d

curl http://localhost:8001/health
# {"status":"ok"}

# List seeded demo product (FLASH-SNEAKER-01, 100 units)
curl http://localhost:8001/api/v1/products

# Place an order with an idempotency key
curl -i -X POST "http://localhost:8001/api/v1/orders?strategy=atomic" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-order-1" \
  -d '{"product_id": 1, "quantity": 2, "customer_id": "alice"}'

# Repeat the exact same command -> HTTP 200 + Idempotent-Replay: true, stock NOT decremented again!
```

### Run Tests

Requires the Compose Postgres running on port `5433` (tests create/drop a separate `stocklock_test` DB):

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q
```

### Reproduce Stress Tests & Benchmarks

```bash
# With .venv activated and docker compose up --build -d running:
python scripts/stress_demo.py
```

## Project Layout

```
app/
  config.py          # Env-driven settings (pool sizing, optimistic retry budget, naive window)
  database.py        # SQLAlchemy engine (pool_pre_ping, right-sized pool) & SessionLocal
  models.py          # Product & Order ORM models + named constraints/indexes
  schemas.py         # Pydantic request/response schemas (strict validation)
  orders.py          # Core engine: 4 strategies, 3-layer idempotency, race-safe cancel
  seed.py            # ON CONFLICT DO NOTHING idempotent demo seeder
  main.py            # FastAPI app, lifespan seed, SQLAlchemyError -> 503 handler
  routers/
    products.py      # Product CRUD endpoints
    orders.py        # Order endpoints & strategy/status mapping
alembic/             # Versioned schema migrations (0001_initial)
scripts/
  stress_demo.py     # Closed-loop HTTP benchmark & idempotency storm harness
tests/               # 17 tests: concurrency, idempotency, API contracts, cancel races
docs/
  BENCHMARKS.md      # Full measured methodology & raw tables
  benchmark_results.log # Raw captured output of the cited stress run
.github/workflows/ci.yml # GitHub Actions: Postgres 16 service + Python 3.13 + pytest
```
