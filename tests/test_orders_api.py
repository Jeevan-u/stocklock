from concurrent.futures import ThreadPoolExecutor

from fastapi.testclient import TestClient

from app.orders import cancel_order


def _make_product(client: TestClient, stock: int = 20, price_cents: int = 1500, sku: str = "SKU-1") -> int:
    resp = client.post(
        "/api/v1/products",
        json={"sku": sku, "name": "Flash Item", "price_cents": price_cents, "stock": stock},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["id"]


def test_health(client: TestClient):
    assert client.get("/health").status_code == 200


def test_product_crud_and_duplicate_sku(client: TestClient):
    pid = _make_product(client, stock=20)
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 20
    assert client.get("/api/v1/products/99999").status_code == 404

    dup = client.post(
        "/api/v1/products",
        json={"sku": "SKU-1", "name": "Duplicate", "price_cents": 100, "stock": 5},
    )
    assert dup.status_code == 409


def test_place_order_decrements_stock_and_insufficient_stock_returns_409(client: TestClient):
    pid = _make_product(client, stock=5, price_cents=2000)

    r1 = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 2, "customer_id": "alice"},
    )
    assert r1.status_code == 201
    body = r1.json()
    assert body["total_price_cents"] == 4000
    assert body["status"] == "CONFIRMED"
    assert body["strategy"] == "atomic"
    assert r1.headers["idempotent-replay"] == "false"
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 3

    r2 = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 4, "customer_id": "bob"},
    )
    assert r2.status_code == 409  # only 3 left, order of 4 must fail without partial decrement
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 3

    # Buying the exact remaining 3 succeeds and drains stock to 0
    r3 = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 3, "customer_id": "carol"},
    )
    assert r3.status_code == 201
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 0

    # 4th unit now rejected
    assert (
        client.post(
            "/api/v1/orders",
            json={"product_id": pid, "quantity": 1, "customer_id": "dave"},
        ).status_code
        == 409
    )


def test_validation_and_strategy_param(client: TestClient):
    pid = _make_product(client, stock=10)

    assert (
        client.post(
            "/api/v1/products",
            json={"sku": "NEG", "name": "Bad", "price_cents": -1, "stock": 5},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/orders",
            json={"product_id": pid, "quantity": 0, "customer_id": "x"},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/orders?strategy=invalid",
            json={"product_id": pid, "quantity": 1, "customer_id": "x"},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/orders",
            json={"product_id": 424242, "quantity": 1, "customer_id": "x"},
        ).status_code
        == 404
    )
    assert client.get("/api/v1/orders/424242").status_code == 404
    assert client.post("/api/v1/orders/424242/cancel").status_code == 404


def test_cancel_restores_stock_once(client: TestClient):
    pid = _make_product(client, stock=10)
    oid = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 3, "customer_id": "alice"},
    ).json()["id"]
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 7

    c1 = client.post(f"/api/v1/orders/{oid}/cancel")
    assert c1.status_code == 200
    assert c1.json()["status"] == "CANCELLED"
    assert c1.headers["already-cancelled"] == "false"
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 10

    # Second cancel is a no-op (idempotent) — does NOT restore stock a second time
    c2 = client.post(f"/api/v1/orders/{oid}/cancel")
    assert c2.status_code == 200
    assert c2.headers["already-cancelled"] == "true"
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 10


def test_concurrent_cancel_restock_exactly_once(client: TestClient):
    """20 threads race to cancel the same order -> stock restored exactly once, never double-refunded."""
    pid = _make_product(client, stock=10)
    oid = client.post(
        "/api/v1/orders",
        json={"product_id": pid, "quantity": 4, "customer_id": "alice"},
    ).json()["id"]
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 6

    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(lambda _: cancel_order(oid), range(20)))

    newly_cancelled_count = sum(1 for _, changed in results if changed)
    assert newly_cancelled_count == 1
    assert all(r.status == "CANCELLED" for r, _ in results)
    assert client.get(f"/api/v1/products/{pid}").json()["stock"] == 10
