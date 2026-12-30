"""Real HTTP flash-sale stress & idempotency benchmark for StockLock.

Runs against a live StockLock API (default http://localhost:8001, Docker Compose stack with
multiple Uvicorn workers + PostgreSQL 16) and measures REAL outcomes — zero fabricated numbers.

Uses closed-loop concurrency with one persistent `http.client.HTTPConnection` per worker thread
(avoids per-request TCP handshakes and `httpx` client scheduling overhead). Any request that fails
even after connection-retry is recorded explicitly as `CONN_ERR` so request accounting is exact.

Usage:
    docker compose up --build -d
    python scripts/stress_demo.py --base-url http://localhost:8001
"""

import argparse
import http.client
import json
import threading
import time
from collections import Counter
from urllib.parse import urlparse

import psycopg

PG_DSN_DEFAULT = "postgresql://stocklock:stocklock@localhost:5433/stocklock"


def _open_conn(host: str, port: int) -> http.client.HTTPConnection:
    return http.client.HTTPConnection(host, port, timeout=30)


def create_product(base_url: str, stock: int, sku: str) -> int:
    parsed = urlparse(base_url)
    body = json.dumps({"sku": sku, "name": f"Drop {sku}", "price_cents": 4999, "stock": stock}).encode()
    for attempt in range(5):
        conn = _open_conn(parsed.hostname, parsed.port or 80)
        try:
            conn.request("POST", "/api/v1/products", body=body, headers={"Content-Type": "application/json"})
            resp = conn.getresponse()
            data = json.loads(resp.read().decode())
            if resp.status == 201:
                return data["id"]
            raise RuntimeError(f"create_product failed: {resp.status} {data}")
        except (OSError, http.client.HTTPException):
            time.sleep(0.3)
        finally:
            conn.close()
    raise RuntimeError("Could not create product after retries")


def run_closed_loop_http(
    base_url: str,
    total_requests: int,
    concurrency: int,
    build_request: callable,
) -> dict:
    """Fire `total_requests` POSTs with `concurrency` persistent-connection worker threads."""
    parsed = urlparse(base_url)
    host = parsed.hostname
    port = parsed.port or 80

    counter_lock = threading.Lock()
    next_idx = 0
    tls = threading.local()

    # Preallocate result slots indexed by request number `i`. Workers run concurrently and
    # finish in non-deterministic order; storing by index (instead of extending shared lists
    # on thread exit) guarantees response[i] always corresponds to build_request(i).
    slots: list[tuple[int, str, dict] | None] = [None] * total_requests
    latencies_ms: list[float] = [0.0] * total_requests

    def fresh_conn() -> http.client.HTTPConnection:
        old = getattr(tls, "conn", None)
        if old is not None:
            try:
                old.close()
            except Exception:
                pass
        tls.conn = _open_conn(host, port)
        return tls.conn

    def do_once(path: str, headers: dict, body: bytes):
        conn = getattr(tls, "conn", None) or fresh_conn()
        conn.request("POST", path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, resp.getheader("Idempotent-Replay", ""), raw

    def worker() -> None:
        nonlocal next_idx
        while True:
            with counter_lock:
                i = next_idx
                next_idx += 1
            if i >= total_requests:
                break

            path, extra_headers, body = build_request(i)
            headers = {"Content-Type": "application/json", **extra_headers}

            status_code, replay_hdr = -1, ""
            raw = b""
            t0 = time.perf_counter()
            for _ in range(4):
                try:
                    status_code, replay_hdr, raw = do_once(path, headers, body)
                    break
                except (OSError, http.client.HTTPException):
                    fresh_conn()
            latencies_ms[i] = (time.perf_counter() - t0) * 1000.0

            try:
                parsed_body = json.loads(raw.decode("utf-8"))
            except ValueError:
                parsed_body = {}
            slots[i] = (status_code, replay_hdr, parsed_body)

    start = time.perf_counter()
    threads = [threading.Thread(target=worker) for _ in range(concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall_s = time.perf_counter() - start

    completed = [s if s is not None else (-1, "", {}) for s in slots]
    statuses = [s[0] for s in completed]
    replay_headers = [s[1] for s in completed]
    bodies = [s[2] for s in completed]
    latencies_ms.sort()

    def pct(p: float) -> float:
        if not latencies_ms:
            return 0.0
        return latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * p))]

    return {
        "wall_s": wall_s,
        "rps": total_requests / wall_s if wall_s > 0 else 0.0,
        "status_counts": dict(Counter(statuses)),
        "p50_ms": pct(0.50),
        "p95_ms": pct(0.95),
        "p99_ms": pct(0.99),
        "bodies": bodies,
        "replay_headers": replay_headers,
    }


def db_product_state(pg_dsn: str, product_id: int) -> tuple[int, int, int, int]:
    """Return (stock, version, confirmed_order_count, confirmed_units_sum) straight from PostgreSQL."""
    with psycopg.connect(pg_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT stock, version FROM products WHERE id = %s", (product_id,))
            stock, version = cur.fetchone()
            cur.execute(
                "SELECT COUNT(*), COALESCE(SUM(quantity), 0) FROM orders "
                "WHERE product_id = %s AND status = 'CONFIRMED'",
                (product_id,),
            )
            cnt, qty_sum = cur.fetchone()
    return stock, version, cnt, qty_sum


def strategy_showdown(base_url: str, pg_dsn: str, buyers: int, stock: int, concurrency: int) -> list[dict]:
    print(f"\n=== 1. STRATEGY SHOWDOWN: {stock} units in stock, {buyers} concurrent HTTP buyers (concurrency={concurrency}) ===")
    rows = []
    run_id = int(time.time())
    for strategy in ("naive", "atomic", "pessimistic", "optimistic"):
        sku = f"SHOW-{strategy.upper()}-{run_id}"
        pid = create_product(base_url, stock, sku)

        res = run_closed_loop_http(
            base_url,
            total_requests=buyers,
            concurrency=concurrency,
            build_request=lambda i, pid=pid, strategy=strategy: (
                f"/api/v1/orders?strategy={strategy}",
                {"Idempotency-Key": f"{sku}-{i}"},
                json.dumps({"product_id": pid, "quantity": 1, "customer_id": f"buyer-{i}"}).encode(),
            ),
        )
        final_stock, _, order_count, qty_sum = db_product_state(pg_dsn, pid)
        sc = res["status_counts"]
        conn_errs = sc.get(-1, 0)
        oversold_units_sold = max(0, qty_sum - stock)  # units confirmed above available stock

        row = {
            "strategy": strategy,
            "http_201": sc.get(201, 0),
            "http_409": sc.get(409, 0),
            "http_503": sc.get(503, 0),
            "conn_err": conn_errs,
            "final_stock_reported": final_stock,
            "confirmed_orders_db": order_count,
            "units_ordered_db": qty_sum,
            "units_sold_above_inventory": oversold_units_sold,
            "lost_stock_decrements": (stock - final_stock) - qty_sum,
            "wall_s": round(res["wall_s"], 3),
            "rps": round(res["rps"], 1),
            "p50_ms": round(res["p50_ms"], 2),
            "p95_ms": round(res["p95_ms"], 2),
            "p99_ms": round(res["p99_ms"], 2),
        }
        rows.append(row)
        print(json.dumps(row))
    return rows


def idempotency_storm(base_url: str, pg_dsn: str, stock: int, requests: int, concurrency: int) -> dict:
    print(f"\n=== 2. IDEMPOTENCY STORM: {requests} simultaneous HTTP requests sharing ONE Idempotency-Key (stock={stock}, concurrency={concurrency}) ===")
    pid = create_product(base_url, stock, f"IDEM-STORM-{int(time.time())}")
    shared_key = f"shared-retry-key-{time.time_ns()}"

    res = run_closed_loop_http(
        base_url,
        total_requests=requests,
        concurrency=concurrency,
        build_request=lambda i: (
            "/api/v1/orders?strategy=atomic",
            {"Idempotency-Key": shared_key},
            json.dumps({"product_id": pid, "quantity": 1, "customer_id": "retrying-customer"}).encode(),
        ),
    )
    unique_order_ids = {b.get("id") for b in res["bodies"] if b.get("id") is not None}
    final_stock, _, order_count, qty_sum = db_product_state(pg_dsn, pid)

    out = {
        "http_requests": requests,
        "http_status_counts": res["status_counts"],
        "distinct_order_ids_returned": len(unique_order_ids),
        "status_200_count": res["status_counts"].get(200, 0),
        "idempotent_replay_header_true_count": sum(1 for h in res["replay_headers"] if h == "true"),
        "orders_rows_in_db": order_count,
        "units_ordered_in_db": qty_sum,
        "stock_remaining": final_stock,
        "wall_s": round(res["wall_s"], 3),
        "rps": round(res["rps"], 1),
    }
    print(json.dumps(out))
    assert out["distinct_order_ids_returned"] == 1
    assert out["orders_rows_in_db"] == 1
    assert out["stock_remaining"] == stock - 1
    return out


def buyer_retry_storm(
    base_url: str, pg_dsn: str, stock: int, num_buyers: int, retries_per_buyer: int, concurrency: int
) -> dict:
    print(
        f"\n=== 3. REALISTIC BUYER RETRY STORM: {num_buyers} buyers x {retries_per_buyer} simultaneous retries each "
        f"({num_buyers * retries_per_buyer} HTTP requests, stock={stock}, concurrency={concurrency}) ==="
    )
    pid = create_product(base_url, stock, f"BUYER-RETRY-{int(time.time())}")
    pairs = [(b, r) for b in range(num_buyers) for r in range(retries_per_buyer)]
    run_tag = time.time_ns()

    def build_stable(i: int):
        buyer_id, _ = pairs[i]
        return (
            "/api/v1/orders?strategy=atomic",
            {"Idempotency-Key": f"buyer-{buyer_id}-{run_tag}"},
            json.dumps({"product_id": pid, "quantity": 1, "customer_id": f"buyer-{buyer_id}"}).encode(),
        )

    res = run_closed_loop_http(base_url, len(pairs), concurrency, build_stable)
    final_stock, _, order_count, qty_sum = db_product_state(pg_dsn, pid)

    # Verify NO buyer ever got two different order IDs back from its retries
    buyer_orders: dict[int, set] = {}
    for (b_idx, _), body in zip(pairs, res["bodies"]):
        if body.get("id") is not None:
            buyer_orders.setdefault(b_idx, set()).add(body["id"])

    max_orders_per_buyer = max((len(v) for v in buyer_orders.values()), default=0)
    out = {
        "total_http_requests": len(pairs),
        "http_status_counts": res["status_counts"],
        "unique_orders_created_in_db": order_count,
        "units_ordered_in_db": qty_sum,
        "stock_remaining": final_stock,
        "max_distinct_orders_per_buyer": max_orders_per_buyer,
        "oversold_units": max(0, qty_sum - stock, -final_stock),
        "wall_s": round(res["wall_s"], 3),
        "rps": round(res["rps"], 1),
        "p50_ms": round(res["p50_ms"], 2),
        "p95_ms": round(res["p95_ms"], 2),
        "p99_ms": round(res["p99_ms"], 2),
    }
    print(json.dumps(out))
    assert max_orders_per_buyer <= 1
    assert out["oversold_units"] == 0
    assert final_stock + qty_sum == stock  # exact inventory conservation (no cancellations)
    return out


def throughput_benchmark(base_url: str, pg_dsn: str, requests: int, stock: int, concurrency: int) -> dict:
    print(f"\n=== 4. ATOMIC THROUGHPUT: {requests} HTTP requests at concurrency={concurrency} (stock={stock}, single hot SKU) ===")
    pid = create_product(base_url, stock, f"THROUGHPUT-{int(time.time())}")
    run_tag = time.time_ns()
    res = run_closed_loop_http(
        base_url,
        total_requests=requests,
        concurrency=concurrency,
        build_request=lambda i: (
            "/api/v1/orders?strategy=atomic",
            {"Idempotency-Key": f"tp-{run_tag}-{i}"},
            json.dumps({"product_id": pid, "quantity": 1, "customer_id": f"buyer-{i}"}).encode(),
        ),
    )
    final_stock, _, order_count, qty_sum = db_product_state(pg_dsn, pid)
    out = {
        "requests": requests,
        "concurrency": concurrency,
        "stock": stock,
        "status_counts": res["status_counts"],
        "final_stock": final_stock,
        "orders_in_db": order_count,
        "units_ordered": qty_sum,
        "oversold_units": max(0, qty_sum - stock, -final_stock),
        "wall_s": round(res["wall_s"], 3),
        "throughput_rps": round(res["rps"], 1),
        "p50_ms": round(res["p50_ms"], 2),
        "p95_ms": round(res["p95_ms"], 2),
        "p99_ms": round(res["p99_ms"], 2),
    }
    print(json.dumps(out))
    assert out["oversold_units"] == 0
    assert stock - final_stock == qty_sum
    assert sum(res["status_counts"].values()) == requests
    return out


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8001")
    parser.add_argument("--pg-dsn", default=PG_DSN_DEFAULT)
    args = parser.parse_args()

    strategy_rows = strategy_showdown(args.base_url, args.pg_dsn, buyers=1000, stock=100, concurrency=100)
    storm_row = idempotency_storm(args.base_url, args.pg_dsn, stock=100, requests=500, concurrency=100)
    buyer_row = buyer_retry_storm(
        args.base_url, args.pg_dsn, stock=100, num_buyers=200, retries_per_buyer=5, concurrency=100
    )
    tp_row = throughput_benchmark(args.base_url, args.pg_dsn, requests=10000, stock=1000, concurrency=100)

    print("\n================ SUMMARY (JSON) ================")
    print(
        json.dumps(
            {
                "strategy_showdown": strategy_rows,
                "idempotency_storm": storm_row,
                "buyer_retry_storm": buyer_row,
                "throughput": tp_row,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
