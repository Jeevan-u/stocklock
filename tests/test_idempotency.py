from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient
from sqlalchemy import func, select

from app.database import SessionLocal
from app.models import Order, Product
from app.orders import InsufficientStockError, place_order


def _product_id(client: TestClient, stock: int = 100) -> int:
    return client.post(
        "/api/v1/products",
        json={"sku": f"IDEM-{stock}", "name": "Drop Item", "price_cents": 5000, "stock": stock},
    ).json()["id"]


def test_sequential_retry_same_key_decrements_stock_once(client: TestClient):
    pid = _product_id(client, stock=50)
    headers = {"Idempotency-Key": "checkout-attempt-abc"}
    body = {"product_id": pid, "quantity": 2, "customer_id": "buyer-1"}

    r1 = client.post("/api/v1/orders", json=body, headers=headers)
    assert r1.status_code == 201
    assert r1.headers["idempotent-replay"] == "false"

    # Client times out and retries exact same request
    r2 = client.post("/api/v1/orders", json=body, headers=headers)
    assert r2.status_code == 200
    assert r2.headers["idempotent-replay"] == "true"
    assert r2.json()["id"] == r1.json()["id"]
    assert r2.json()["order_number"] == r1.json()["order_number"]

    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 48  # only ONE decrement of 2


def test_same_key_different_payload_rejected(client: TestClient):
    pid = _product_id(client, stock=50)
    headers = {"Idempotency-Key": "shared-key-1"}

    r1 = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 1, "customer_id": "buyer-1"},
        headers=headers,
    )
    assert r1.status_code == 201

    # Same key, different quantity -> 409 conflict, no stock change
    r2 = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 3, "customer_id": "buyer-1"},
        headers=headers,
    )
    assert r2.status_code == 409

    # Same key, different customer -> 409 conflict
    r3 = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 1, "customer_id": "buyer-2"},
        headers=headers,
    )
    assert r3.status_code == 409

    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 49


def test_concurrent_same_idempotency_key_64_threads_creates_exactly_one_order(client: TestClient):
    """64 threads simultaneously submit the SAME Idempotency-Key (flash-sale retry storm).

    Expected: exactly 1 order row in Postgres, stock decremented exactly once,
    and EVERY thread gets the SAME order ID back (zero errors, zero 409s).
    """
    pid = _product_id(client, stock=100)

    def attempt(i: int):
        try:
            return place_order(
                product_id=pid,
                quantity=2,
                customer_id="flash-buyer",
                idempotency_key="concurrent-storm-key",
                strategy="atomic",
            )
        except Exception as exc:  # pragma: no cover - failure diagnostic
            return exc

    with ThreadPoolExecutor(max_workers=64) as pool:
        results = list(pool.map(attempt, range(64)))

    assert all(not isinstance(r, Exception) for r in results), results
    order_ids = {r.id for r in results}
    assert len(order_ids) == 1  # every caller got the exact same order

    created_flags = [r.replayed for r in results]
    assert created_flags.count(False) == 1  # exactly one creator
    assert created_flags.count(True) == 63  # 63 idempotent replays

    # Verify directly in Postgres
    with SessionLocal() as session:
        row_count = session.scalar(select(func.count(Order.id)).where(Order.product_id == pid))
        stock = session.scalar(select(Product.stock).where(Product.id == pid))
    assert row_count == 1
    assert stock == 98


def test_idempotent_retries_do_not_bypass_out_of_stock(client: TestClient):
    """Two distinct buyers race for the LAST unit; a retry from the loser must still get 409."""
    pid = _product_id(client, stock=1)

    winner = place_order(pid, 1, "buyer-A", idempotency_key="key-A", strategy="atomic")
    assert winner.quantity == 1

    for _ in range(5):
        try:
            place_order(pid, 1, "buyer-B", idempotency_key="key-B", strategy="atomic")
            raise AssertionError("Expected InsufficientStockError for out-of-stock buyer")
        except InsufficientStockError:
            pass

    # Winner's own key also still replays on stock=0, and a fresh stock=1 product behaves the same
    # for pessimistic and optimistic strategies too.
    replay_a = place_order(pid, 1, "buyer-A", idempotency_key="key-A", strategy="atomic")
    assert replay_a.replayed is True and replay_a.id == winner.id

    for strategy in ("atomic", "pessimistic", "optimistic"):
        fresh_pid = _create_stock_one_product(sku=f"ONE-{strategy}")
        w = place_order(fresh_pid, 1, "buyer-A", idempotency_key=f"kw-{strategy}", strategy=strategy)
        replay = place_order(fresh_pid, 1, "buyer-A", idempotency_key=f"kw-{strategy}", strategy=strategy)
        assert replay.replayed is True
        assert replay.id == w.id


def test_concurrent_same_key_racing_for_last_unit_all_get_winner_order():
    """Regression test for subtle distributed race:

    Stock = 1, and 64 threads fire SIMULTANEOUSLY with the SAME idempotency key.
    Losers block on the product row lock while the winner decrements stock 1 -> 0 and commits.
    When losers wake up and see stock == 0, they must recognize their own idempotency key
    on the committed order and return it (replayed=True) — NEVER a false 409 Out-of-Stock!

    Repeated across 15 rounds to catch timing-dependent races.
    """
    for round_no in range(15):
        pid = _create_stock_one_product(sku=f"LAST-UNIT-{round_no}")
        key = f"last-unit-race-{round_no}"

        def attempt(i: int):
            return place_order(pid, 1, "same-customer", idempotency_key=key, strategy="atomic")

        with ThreadPoolExecutor(max_workers=64) as pool:
            results = list(pool.map(attempt, range(64)))

        order_ids = {r.id for r in results}
        assert len(order_ids) == 1  # all 64 callers received the SAME order
        assert sum(1 for r in results if not r.replayed) == 1
        assert sum(1 for r in results if r.replayed) == 63

        with SessionLocal() as session:
            stock = session.scalar(select(Product.stock).where(Product.id == pid))
            count = session.scalar(select(func.count(Order.id)).where(Order.product_id == pid))
        assert stock == 0 and count == 1


def _create_stock_one_product(sku: str) -> int:
    with SessionLocal() as session:
        p = Product(sku=sku, name="Single Unit Drop", price_cents=9999, stock=1)
        session.add(p)
        session.commit()
        return p.id
