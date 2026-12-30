"""Order placement engine with pluggable concurrency control strategies and idempotency.

Strategies (all non-naive strategies increment `Product.version` on every mutation so they
can safely run CONCURRENTLY against the same product without corrupting each other):

  - atomic       : single conditional `UPDATE ... WHERE stock >= quantity` (recommended default).
                   Postgres row locking + predicate re-evaluation (EvalPlanQual) guarantees
                   stock never goes negative, in ONE round-trip.
  - pessimistic  : `SELECT ... FOR UPDATE` row lock, check stock in Python, then UPDATE.
                   Serializes buyers on the hot product row for the whole transaction.
  - optimistic   : unlocked read of (stock, version), then conditional
                   `UPDATE ... WHERE version = :seen_version`; retries with jittered backoff
                   when another writer committed first.
  - naive        : classic read-modify-write in Python (`stock = read_stock - qty`) with NO lock
                   and NO conditional WHERE guard. Provided ONLY to demonstrate overselling
                   and lost updates under concurrency (used by stress demo + comparison test).

Thread-safety rule: NO SQLAlchemy `Session` is ever shared across threads. Every function
here opens its own short-lived `SessionLocal()` transaction.

Idempotency:
  - `idempotency_key` has a UNIQUE index (`uq_orders_idempotency_key`).
  - Stock decrement + order INSERT happen in the SAME database transaction, so a duplicate-key
    IntegrityError rolls back BOTH (never decrements stock for a rejected duplicate).
  - On concurrent duplicate keys, Postgres makes the second INSERT wait on the unique index until
    the first transaction commits, then raises UniqueViolation; we rollback, read the committed
    winner's row in a fresh transaction, and return it with `replayed=True`.
  - Reusing the same key with a DIFFERENT (product, quantity, customer) fingerprint raises
    `IdempotencyConflictError` (HTTP 409) instead of silently returning an unrelated order.
"""

import hashlib
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.config import settings
from app.database import SessionLocal
from app.models import Order, Product

IDEMPOTENCY_CONSTRAINT = "uq_orders_idempotency_key"


# ---------------------------------------------------------------------------
# Domain exceptions (mapped to HTTP status codes in routers)
# ---------------------------------------------------------------------------
class StockLockError(Exception):
    pass


class ProductNotFoundError(StockLockError):
    pass


class OrderNotFoundError(StockLockError):
    pass


class InsufficientStockError(StockLockError):
    pass


class ContentionTimeoutError(StockLockError):
    """Optimistic locking exhausted its retry budget due to extreme contention (transient)."""


class IdempotencyConflictError(StockLockError):
    """Idempotency-Key already exists for a different request payload."""


# ---------------------------------------------------------------------------
# Result DTO (plain data — never leaks an ORM instance bound to a closed Session)
# ---------------------------------------------------------------------------
@dataclass
class OrderResult:
    id: int
    order_number: str
    product_id: int
    customer_id: str
    quantity: int
    unit_price_cents: int
    total_price_cents: int
    status: str
    strategy: str
    idempotency_key: str
    created_at: datetime
    cancelled_at: datetime | None
    replayed: bool = False
    attempts: int = 1


def _to_result(order: Order, replayed: bool = False, attempts: int = 1) -> OrderResult:
    return OrderResult(
        id=order.id,
        order_number=order.order_number,
        product_id=order.product_id,
        customer_id=order.customer_id,
        quantity=order.quantity,
        unit_price_cents=order.unit_price_cents,
        total_price_cents=order.total_price_cents,
        status=order.status,
        strategy=order.strategy,
        idempotency_key=order.idempotency_key,
        created_at=order.created_at,
        cancelled_at=order.cancelled_at,
        replayed=replayed,
        attempts=attempts,
    )


def compute_request_hash(product_id: int, quantity: int, customer_id: str) -> str:
    canonical = f"{product_id}:{quantity}:{customer_id}".encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _is_idempotency_violation(exc: IntegrityError) -> bool:
    orig = getattr(exc, "orig", None)
    diag = getattr(orig, "diag", None)
    constraint = getattr(diag, "constraint_name", None)
    if constraint is not None:
        return constraint == IDEMPOTENCY_CONSTRAINT
    return IDEMPOTENCY_CONSTRAINT in str(exc)


def _fetch_existing_by_key(session: Session, key: str) -> Order | None:
    return session.scalar(select(Order).where(Order.idempotency_key == key))


def _replay_or_conflict(existing: Order, request_hash: str) -> OrderResult:
    if existing.request_hash != request_hash:
        raise IdempotencyConflictError(
            "Idempotency-Key was already used with different request parameters"
        )
    return _to_result(existing, replayed=True)


def _finish_replay(session: Session, existing: Order, req_hash: str) -> OrderResult:
    """Build plain-DTO replay result BEFORE rollback (rollback expires ORM attributes)."""
    result = _replay_or_conflict(existing, req_hash)
    session.rollback()
    return result


def _build_order(
    product_id: int,
    quantity: int,
    unit_price_cents: int,
    customer_id: str,
    strategy: str,
    idempotency_key: str,
    request_hash: str,
) -> Order:
    return Order(
        order_number=str(uuid4()),
        product_id=product_id,
        customer_id=customer_id,
        quantity=quantity,
        unit_price_cents=unit_price_cents,
        total_price_cents=unit_price_cents * quantity,
        status="CONFIRMED",
        strategy=strategy,
        idempotency_key=idempotency_key,
        request_hash=request_hash,
    )


# ---------------------------------------------------------------------------
# Strategies
# ---------------------------------------------------------------------------
def _place_atomic(
    product_id: int, quantity: int, customer_id: str, key: str, req_hash: str
) -> OrderResult:
    """Single conditional UPDATE: Postgres handles row lock + predicate check atomically."""
    with SessionLocal() as session:
        try:
            row = session.execute(
                update(Product)
                .where(Product.id == product_id, Product.stock >= quantity)
                .values(stock=Product.stock - quantity, version=Product.version + 1)
                .returning(Product.price_cents)
            ).first()

            if row is None:
                # Could be out-of-stock OR a concurrent request with the SAME idempotency key just
                # committed and consumed the stock we were waiting on. Always check the key first.
                existing = _fetch_existing_by_key(session, key)
                if existing is not None:
                    return _finish_replay(session, existing, req_hash)
                # Distinguish nonexistent product (404) from insufficient stock (409)
                product_exists = session.scalar(select(Product.id).where(Product.id == product_id))
                session.rollback()
                if product_exists is None:
                    raise ProductNotFoundError(f"Product {product_id} not found")
                raise InsufficientStockError("Not enough stock available")

            order = _build_order(
                product_id, quantity, row[0], customer_id, "atomic", key, req_hash
            )
            session.add(order)
            session.commit()
            return _to_result(order)
        except IntegrityError as exc:
            session.rollback()
            if not _is_idempotency_violation(exc):
                raise
            existing = _fetch_existing_by_key(session, key)
            if existing is None:
                raise
            return _finish_replay(session, existing, req_hash)


def _place_pessimistic(
    product_id: int, quantity: int, customer_id: str, key: str, req_hash: str
) -> OrderResult:
    """Explicit row-level write lock (`SELECT ... FOR UPDATE`) held until commit."""
    with SessionLocal() as session:
        try:
            product = session.scalar(
                select(Product).where(Product.id == product_id).with_for_update()
            )
            if product is None:
                session.rollback()
                raise ProductNotFoundError(f"Product {product_id} not found")
            if product.stock < quantity:
                existing = _fetch_existing_by_key(session, key)
                if existing is not None:
                    return _finish_replay(session, existing, req_hash)
                session.rollback()
                raise InsufficientStockError("Not enough stock available")

            product.stock = product.stock - quantity
            product.version = product.version + 1
            order = _build_order(
                product_id, quantity, product.price_cents, customer_id, "pessimistic", key, req_hash
            )
            session.add(order)
            session.commit()
            return _to_result(order)
        except IntegrityError as exc:
            session.rollback()
            if not _is_idempotency_violation(exc):
                raise
            existing = _fetch_existing_by_key(session, key)
            if existing is None:
                raise
            return _finish_replay(session, existing, req_hash)


def _place_optimistic(
    product_id: int, quantity: int, customer_id: str, key: str, req_hash: str
) -> OrderResult:
    """Version-checked compare-and-swap UPDATE with bounded jittered retries.

    Each attempt runs in a FRESH transaction (old snapshots are rolled back immediately).
    """
    max_attempts = max(1, settings.optimistic_max_retries)

    for attempt in range(1, max_attempts + 1):
        with SessionLocal() as session:
            row = session.execute(
                select(Product.stock, Product.version, Product.price_cents).where(
                    Product.id == product_id
                )
            ).first()
            if row is None:
                session.rollback()
                raise ProductNotFoundError(f"Product {product_id} not found")

            seen_stock, seen_version, price_cents = row
            if seen_stock < quantity:
                existing = _fetch_existing_by_key(session, key)
                if existing is not None:
                    return _finish_replay(session, existing, req_hash)
                session.rollback()
                raise InsufficientStockError("Not enough stock available")

            updated_count = session.execute(
                update(Product)
                .where(Product.id == product_id, Product.version == seen_version)
                .values(stock=seen_stock - quantity, version=seen_version + 1)
            ).rowcount

            if updated_count == 0:
                # Another transaction committed a write to this product first -> retry on fresh state.
                session.rollback()
                if attempt < max_attempts:
                    # Jittered exponential backoff (capped) to avoid lockstep retry collisions
                    cap_ms = min(20.0, 0.5 * (2 ** min(attempt - 1, 5)))
                    time.sleep(random.uniform(0.2, cap_ms) / 1000.0)
                    continue
                break

            order = _build_order(
                product_id, quantity, price_cents, customer_id, "optimistic", key, req_hash
            )
            session.add(order)
            try:
                session.commit()
                return _to_result(order, attempts=attempt)
            except IntegrityError as exc:
                session.rollback()
                if not _is_idempotency_violation(exc):
                    raise
                existing = _fetch_existing_by_key(session, key)
                if existing is None:
                    raise
                return _finish_replay(session, existing, req_hash)

    raise ContentionTimeoutError(
        f"Optimistic lock retry budget exhausted after {max_attempts} attempts"
    )


def _place_naive(
    product_id: int, quantity: int, customer_id: str, key: str, req_hash: str
) -> OrderResult:
    """UNSAFE demonstration strategy: classic unguarded read-modify-write lost update.

    1. SELECT stock (no lock)
    2. Simulate normal handler latency between read and write (see `naive_race_window_ms`)
    3. Check stock > 0 and write `stock = read_stock - qty` (overwrites concurrent writers!)

    Under concurrency, N threads all read stock=50 and all write stock=49 -> 100 orders created
    for 50 units of inventory (oversell), while `stock` appears positive or goes negative.
    """
    with SessionLocal() as session:
        try:
            product = session.get(Product, product_id)
            if product is None:
                session.rollback()
                raise ProductNotFoundError(f"Product {product_id} not found")

            if settings.naive_race_window_ms > 0:
                time.sleep(settings.naive_race_window_ms / 1000.0)

            if product.stock < quantity:
                session.rollback()
                raise InsufficientStockError("Not enough stock available")

            # BUG (intentional): blind assignment computed from stale snapshot, no WHERE guard.
            product.stock = product.stock - quantity
            order = _build_order(
                product_id, quantity, product.price_cents, customer_id, "naive", key, req_hash
            )
            session.add(order)
            session.commit()
            return _to_result(order)
        except IntegrityError as exc:
            session.rollback()
            if not _is_idempotency_violation(exc):
                raise
            existing = _fetch_existing_by_key(session, key)
            if existing is None:
                raise
            return _replay_or_conflict(existing, req_hash)


_STRATEGIES = {
    "atomic": _place_atomic,
    "pessimistic": _place_pessimistic,
    "optimistic": _place_optimistic,
    "naive": _place_naive,
}


def place_order(
    product_id: int,
    quantity: int,
    customer_id: str,
    idempotency_key: str | None = None,
    strategy: str = "atomic",
) -> OrderResult:
    """Public entrypoint used by both the HTTP API and direct concurrency tests.

    Opens and closes its own database Session per call -> safe to call from many threads.
    """
    if strategy not in _STRATEGIES:
        raise ValueError(f"Unknown strategy '{strategy}'")
    key = (idempotency_key or "").strip() or f"auto-{uuid4()}"
    req_hash = compute_request_hash(product_id, quantity, customer_id)

    # Layer 1 (fast-path pre-check): if this idempotency key already completed, return its stored
    # order IMMEDIATELY without locking or writing to the hot product row (works even when stock=0
    # and avoids dead-tuple/WAL write amplification from client retries on flash-sale rows).
    with SessionLocal() as session:
        existing = _fetch_existing_by_key(session, key)
        if existing is not None:
            return _finish_replay(session, existing, req_hash)

    # Layer 2 & 3 (inside strategy): atomic unique-index insert (rollback on conflict + re-read)
    # plus out-of-stock recheck so concurrent same-key retries for the LAST unit return the
    # winner's committed order rather than a false 409.
    return _STRATEGIES[strategy](product_id, quantity, customer_id, key, req_hash)


def cancel_order(order_id: int) -> tuple[OrderResult, bool]:
    """Cancel an order and restore stock AT MOST ONCE, even under concurrent cancel requests.

    Locks the order row FOR UPDATE; if status is already CANCELLED, returns immediately without
    touching stock. Otherwise restores stock (bumping version) and flips status in one transaction.
    Returns (order_result, newly_cancelled).
    """
    with SessionLocal() as session:
        order = session.scalar(select(Order).where(Order.id == order_id).with_for_update())
        if order is None:
            session.rollback()
            raise OrderNotFoundError(f"Order {order_id} not found")

        if order.status == "CANCELLED":
            session.rollback()
            return _to_result(order), False

        session.execute(
            update(Product)
            .where(Product.id == order.product_id)
            .values(stock=Product.stock + order.quantity, version=Product.version + 1)
        )
        order.status = "CANCELLED"
        order.cancelled_at = datetime.now(timezone.utc)
        session.commit()
        return _to_result(order), True
