"""Concurrency proof tests: run real concurrent DB transactions from many threads.

IMPORTANT: every thread calls `place_order(...)`, which opens its OWN `SessionLocal()`
transaction. A SQLAlchemy Session is never shared across threads.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from sqlalchemy import func, select

from app.database import SessionLocal
from app.models import Order, Product
from app.orders import (
    ContentionTimeoutError,
    InsufficientStockError,
    place_order,
)


@dataclass
class RaceSummary:
    succeeded: int
    out_of_stock_rejections: int
    other_errors: int
    order_ids: list[int]


def _create_product(stock: int, sku: str) -> int:
    with SessionLocal() as session:
        p = Product(sku=sku, name=f"Test {sku}", price_cents=1000, stock=stock)
        session.add(p)
        session.commit()
        return p.id


def _run_race(
    product_id: int,
    attempts: int,
    threads: int,
    strategy: str,
    quantity: int = 1,
) -> RaceSummary:
    def buy(i: int) -> str | int:
        try:
            res = place_order(
                product_id=product_id,
                quantity=quantity,
                customer_id=f"buyer-{i}",
                idempotency_key=f"{strategy}-{product_id}-{i}",
                strategy=strategy,
            )
            return res.id
        except InsufficientStockError:
            return "OOS"
        except ContentionTimeoutError:
            return "CONTENTION"
        except Exception:
            return "ERROR"

    with ThreadPoolExecutor(max_workers=threads) as pool:
        outcomes = list(pool.map(buy, range(attempts)))

    ids = [o for o in outcomes if isinstance(o, int)]
    oos = outcomes.count("OOS")
    errors = outcomes.count("ERROR") + outcomes.count("CONTENTION")
    return RaceSummary(len(ids), oos, errors, ids)


def _product_state(product_id: int) -> tuple[int, int, int]:
    """Return (current_stock, order_count, sum_of_confirmed_quantity)."""
    with SessionLocal() as session:
        stock = session.scalar(select(Product.stock).where(Product.id == product_id))
        count, qty_sum = session.execute(
            select(func.count(Order.id), func.coalesce(func.sum(Order.quantity), 0)).where(
                Order.product_id == product_id, Order.status == "CONFIRMED"
            )
        ).one()
    return stock, count, qty_sum


import pytest  # noqa: E402


@pytest.mark.parametrize("strategy", ["atomic", "pessimistic", "optimistic"])
def test_safe_strategies_zero_oversell_under_high_contention(strategy: str):
    """50 units in stock, 300 concurrent buyers across 48 threads -> exactly 50 units sold, 0 left, 0 oversold."""
    initial_stock = 50
    pid = _create_product(initial_stock, sku=f"SAFE-{strategy}")

    summary = _run_race(pid, attempts=300, threads=48, strategy=strategy)
    stock, order_count, qty_sum = _product_state(pid)

    assert summary.other_errors == 0  # no unexpected exceptions or retry-budget timeouts
    assert summary.succeeded == initial_stock  # all 50 units sold
    assert order_count == initial_stock  # exactly 50 order rows
    assert qty_sum == initial_stock  # exactly 50 units accounted for in orders
    assert stock == 0  # stock drained to exactly 0, never negative
    assert len(set(summary.order_ids)) == initial_stock


def test_atomic_multi_unit_quantities_exact_conservation():
    """100 units available; 100 concurrent buyers each requesting 3 units (300 units demanded).

    Conservation law: stock_remaining + sum(order.quantities) == initial_stock always.
    Since each order is atomic (all-or-nothing), leftover stock must be < 3 (0, 1, or 2).
    """
    initial_stock = 100
    pid = _create_product(initial_stock, sku="MULTI-QTY")

    summary = _run_race(pid, attempts=100, threads=40, strategy="atomic", quantity=3)
    stock, order_count, qty_sum = _product_state(pid)

    assert summary.other_errors == 0
    assert stock + qty_sum == initial_stock  # exact conservation, zero lost or invented units
    assert stock in (0, 1, 2)  # maximal sale: not enough for another full order of 3
    assert order_count == summary.succeeded
    assert qty_sum <= initial_stock


def test_mixed_safe_strategies_concurrently_never_oversell():
    """atomic + pessimistic + optimistic all hammering the SAME product simultaneously.

    Safe because every non-naive strategy increments `version` and respects row locks/predicates.
    """
    initial_stock = 60
    pid = _create_product(initial_stock, sku="MIXED-MODES")

    mixed_list = (["atomic"] * 60) + (["pessimistic"] * 60) + (["optimistic"] * 60)

    def buy(strategy: str):
        try:
            return place_order(pid, 1, "buyer-mix", strategy=strategy).id
        except (InsufficientStockError, ContentionTimeoutError):
            return None

    with ThreadPoolExecutor(max_workers=60) as pool:
        results = list(pool.map(buy, mixed_list))

    stock, order_count, qty_sum = _product_state(pid)
    ids = [r for r in results if r is not None]
    assert stock >= 0
    assert stock + qty_sum == initial_stock  # exact stock/order conservation
    assert qty_sum <= initial_stock
    assert len(set(ids)) == order_count == len(ids)  # no duplicate order rows, no lost commits


def test_naive_strategy_oversells_under_same_contention():
    """Control experiment: identical contention with `naive` read-modify-write MUST oversell.

    This proves our test workload is genuinely concurrent and that `atomic`/`pessimistic`/
    `optimistic` are what prevent overselling — not a test harness that accidentally serializes.
    """
    initial_stock = 50
    pid = _create_product(initial_stock, sku="NAIVE-OVERSOLD")

    _run_race(pid, attempts=200, threads=48, strategy="naive")
    stock, order_count, qty_sum = _product_state(pid)

    # Overselling means either inventory went negative OR confirmed orders exceed available stock.
    oversold_units = max(0, qty_sum - initial_stock, -stock)
    assert oversold_units > 0, (
        f"Expected naive strategy to oversell under 200-thread contention, got stock={stock}, "
        f"order_count={order_count}, qty_sum={qty_sum}"
    )
