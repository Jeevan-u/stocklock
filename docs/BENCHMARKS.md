# StockLock — Local Benchmark & Stress-Test Methodology

Every number in this repository comes from an actual run of `scripts/stress_demo.py` or `pytest` on the Docker Compose stack. Nothing is extrapolated or simulated in the reporting layer.

## Environment

- **Host:** Apple Silicon Mac (arm64, 8 CPU cores), macOS, Python 3.13.7 (test runner & load client).
- **Containers (Docker Desktop 29.8.0, Docker Compose):**
  - `stocklock-api`: Python 3.13-slim, Uvicorn with **4 worker processes** (`UVICORN_WORKERS=4`), SQLAlchemy engine `pool_size=10`, `max_overflow=10` per process (≤ 80 DB connections total).
  - `stocklock-db`: `postgres:16-alpine`, `max_connections=150`.
- **Load client:** `scripts/stress_demo.py` uses **closed-loop concurrency** with one persistent `http.client.HTTPConnection` (HTTP/1.1 keep-alive) per worker thread. Every response is stored at its request index `i` (`slots[i]`) so per-buyer correlation is exact even when threads finish out of order. Raw log of the cited run: [`benchmark_results.log`](benchmark_results.log).

## Reproduce

```bash
docker compose down -v
docker compose up --build -d
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q                     # 17 tests
python scripts/stress_demo.py # all 4 stress & benchmark sections
```

---

## 1. Strategy Showdown — Oversell & Throughput Comparison

**Workload:** 100 units in stock on a single SKU; **1,000 distinct HTTP buyers** (`concurrency=100`, closed-loop), each sending a **distinct** `Idempotency-Key` and `quantity=1` to `POST /api/v1/orders?strategy=<name>`. Database state is read **directly from PostgreSQL** after each run (`stock`, `COUNT(*)`, `SUM(quantity)` on `CONFIRMED` orders).

> **Fair-disclosure note on `naive`:** `naive` is an intentionally broken read-modify-write baseline with a configurable `NAIVE_RACE_WINDOW_MS=5.0` sleep between `SELECT` and `UPDATE` (modeling real per-request handler work — JSON serialization, validation, downstream calls — that creates a race window between read and write). The three safe strategies have **no artificial sleep**. Even with that 5 ms delay, `naive` was **2.75× slower** than `atomic` (420.9 vs 1,156.4 req/s) due to row-lock blocking at commit time.

| Strategy | HTTP 201 | HTTP 409 | HTTP 503 / conn err | Confirmed orders in DB | Units ordered in DB | Units sold above inventory | Final `stock` reported | Wall time | Throughput | p50 / p95 / p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `naive` (unsafe demo) | 1,000 | 0 | 0 / 0 | **1,000** | **1,000** | **900** (10× stock!) | **76** (976 lost decrements) | 2.376 s | 420.9 req/s | 183.63 / 590.84 / 883.81 |
| `atomic` (default) | **100** | 900 | 0 / 0 | **100** | **100** | **0** | **0** | 0.865 s | **1,156.4 req/s** | 55.33 / 255.72 / 606.35 |
| `pessimistic` | **100** | 900 | 0 / 0 | **100** | **100** | **0** | **0** | 1.104 s | **906.0 req/s** | 94.20 / 207.21 / **254.58** |
| `optimistic` | **100** | 900 | 0 / 0 | **100** | **100** | **0** | **0** | 1.418 s | **705.2 req/s** | 63.92 / 658.52 / 932.57 |

### What the numbers prove

1. **Oversell vs lost updates in `naive`:**
   - 1,000 orders were confirmed (`orders` rows + `SUM(quantity) = 1,000`), **900 units above the 100 units that existed**.
   - Yet `products.stock` still read **76** — positive! Only **24** net decrements survived out of 1,000 writes (`100 − 76 = 24`), meaning **976 decrements were overwritten (lost updates)**. An engineer watching only the `stock` column would think stock barely moved while the warehouse had 1,000 paid orders for 100 sneakers.
2. **All three safe strategies gave identical correctness:** 100 orders, 100 units sold, `stock = 0`, 0 oversold, 0 unexpected `503`s or connection errors at concurrency 100.
3. **Tradeoffs among safe strategies on a single hot SKU:**
   - **`atomic` won throughput (1,156.4 req/s — +27.6% over pessimistic, +64.0% over optimistic) and p50 latency (55.33 ms)** because it decrements stock in **one SQL round-trip** without a separate `SELECT`, holding the Postgres tuple lock only for the `UPDATE` statement rather than for a read-check-write Python sequence.
   - **`atomic`'s p99 (606.35 ms) is higher than `pessimistic`'s (254.58 ms):** under 100-way contention on one row, blocked `UPDATE` transactions queue on the tuple lock and Postgres re-evaluates `WHERE stock >= 1` via EvalPlanQual as each holder commits or rolls back. Pessimistic locking's explicit `FOR UPDATE` queue gave a tighter tail in this run (`p95 207 ms`, `p99 255 ms`) while sacrificing median latency and throughput (extra `SELECT` round-trip + longer lock hold including ORM `UPDATE` and `INSERT`).
   - **`optimistic` suffered retry amplification on a single hot row:** `p50` was fast (63.92 ms, when a transaction got through on attempt 1) but `p95`/`p99` blew out to **658.52 / 932.57 ms** due to version-conflict retries with backoff. Optimistic locking is best when conflicts are rare (low contention or partitioned inventory), not for 100-way contention on one SKU. Even so, with `OPTIMISTIC_MAX_RETRIES=40` and jittered backoff it recorded **0 retry-exhaustion `503`s**.

---

## 2. Idempotency Storm — 500 Simultaneous Requests, One `Idempotency-Key`

**Workload:** 500 HTTP requests with `concurrency=100`, all sharing the **same** `Idempotency-Key`, `product_id`, `quantity=1`, `customer_id` on a product with `stock=100`.

| Metric | Measured |
|---|---|
| HTTP status counts | **`{"201": 1, "200": 499}`** |
| Responses with `Idempotent-Replay: true` | **499** (matches HTTP 200 count 499/499) |
| Distinct order IDs returned to clients | **1** |
| Order rows in PostgreSQL | **1** |
| Units decremented from stock (`100 → 99`) | **1** (`stock_remaining = 99`) |
| Wall time / throughput | **0.236 s / 2,114.4 req/s** |

**Why throughput is higher here (2,114.4 req/s) than normal order placement:** 499 of 500 requests hit **Layer 1** — the non-locking pre-check `SELECT` on the indexed `idempotency_key`. Replays never lock or `UPDATE` the hot `products` row, so they produce **zero row-lock contention, zero dead tuples, and zero WAL writes** on the hot product row and can run in parallel.

---

## 3. Realistic Buyer Retry Storm — 200 Buyers × 5 Concurrent Retries

**Workload:** **200 distinct buyers**, each firing **5 simultaneous retries** of their checkout request (same `Idempotency-Key` per buyer, distinct keys across buyers) = **1,000 HTTP requests** at `concurrency=100` against **100 units** of stock.

| Metric | Measured |
|---|---|
| HTTP status counts | **`{"201": 100, "200": 400, "409": 500}`** (sums to 1,000) |
| Unique orders created in DB | **100** |
| Units ordered in DB / stock remaining | **100 / 0** |
| Oversold units | **0** |
| Max distinct order IDs returned to any single buyer | **1** |
| Wall time / throughput | **0.991 s / 1,008.6 req/s** |
| p50 / p95 / p99 latency | **54.61 / 353.52 / 548.76 ms** |

**Arithmetic self-check of correctness:**
- 100 of the 200 buyers won inventory → **100 HTTP 201** first-time creations, exactly matching **100 rows** in `orders` and **0 stock remaining**.
- Those 100 winning buyers each fired 4 extra retries → `100 × 4 = 400` retries received **HTTP 200 with `Idempotent-Replay: true`** returning the buyer's original order (`max_distinct_orders_per_buyer = 1`).
- The 100 buyers who arrived after stock hit `0` each fired 5 attempts → `100 × 5 = 500` requests all received **HTTP 409 Insufficient Stock** — **zero false replays** (a loser's key never returns another buyer's order) and **zero oversells**.

---

## 4. Single-Hot-SKU Throughput Benchmark

**Workload:** **10,000 HTTP requests** at `concurrency=100` on **one product with `stock=1,000`**, each request using a fresh `Idempotency-Key` (`strategy=atomic`), measuring sustained hot-row contention on both order creation and out-of-stock rejection.

| Metric | Measured |
|---|---|
| HTTP status counts | **`{"201": 1,000, "409": 9,000}`** (0 × 503, 0 connection errors) |
| Orders in DB / final stock | **1,000 / 0** |
| Oversold units | **0** (`stock - final_stock == SUM(quantity) == 1,000`) |
| Wall time | **7.576 s** |
| **Total HTTP throughput (201 + 409 combined)** | **1,320.0 req/s** |
| p50 / p95 / p99 latency | **65.50 / 161.04 / 349.54 ms** |

> **What this measures (and what it does not):** this is a deliberately brutal *single-row hotspot* test — every one of the 10,000 requests contends on one tuple in `products`. Real catalogs spread traffic across many SKUs (sharding contention across rows), which scales far beyond a single row's lock serialization limit. We report the single-SKU number precisely because flash sales create hot spots.

---

## Test Suite Summary

`pytest -q`: **17 passed in 2.83 s** against a dedicated `stocklock_test` database created/dropped via Alembic migrations (never touches the dev DB).

Coverage highlights:
- **0 oversell under 48-thread contention (300 attempts for 50 units)** for `atomic`, `pessimistic`, and `optimistic` — and `naive` demonstrably oversells on the identical workload (proving the test harness truly races and doesn't accidentally serialize requests).
- Exact inventory conservation (`stock + SUM(quantity) == initial_stock`) with multi-unit orders (`quantity=3`).
- Mixed safe strategies (`atomic` + `pessimistic` + `optimistic`) hitting the same product simultaneously with exact conservation.
- 64-thread concurrent same-key storm → 1 order row, 63 replays, all callers get identical order ID.
- **15 rounds × 64 threads racing for the LAST unit with the same key** → all 64 callers receive the winner's order, 1 creation + 63 replays per round (regression test for the out-of-stock/idempotency ordering bug).
- Idempotency-key reuse with a different payload → `409` conflict.
- 20 concurrent cancels on one order → stock restored **exactly once** (`newly_cancelled_count == 1`).
