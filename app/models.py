from datetime import datetime

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class Product(Base):
    __tablename__ = "products"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    sku: Mapped[str] = mapped_column(String(64), unique=True, index=True, nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    price_cents: Mapped[int] = mapped_column(Integer, nullable=False)

    # Available units. Note: non-negativity is enforced by safe strategies via
    # `UPDATE ... WHERE stock >= quantity` (or under FOR UPDATE lock), NOT by a DB CHECK,
    # so the intentionally unsafe `naive` strategy can demonstrate negative stock oversells.
    stock: Mapped[int] = mapped_column(Integer, nullable=False)

    # Monotonically incremented on EVERY stock mutation (atomic, pessimistic, optimistic, cancel).
    # Powers optimistic locking and makes all safe strategies mutually compatible.
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )

    __table_args__ = (CheckConstraint("price_cents >= 0", name="ck_products_price_nonnegative"),)


class Order(Base):
    __tablename__ = "orders"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    order_number: Mapped[str] = mapped_column(String(36), nullable=False)
    product_id: Mapped[int] = mapped_column(
        ForeignKey("products.id", ondelete="RESTRICT"), index=True, nullable=False
    )
    customer_id: Mapped[str] = mapped_column(String(100), index=True, nullable=False)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    total_price_cents: Mapped[int] = mapped_column(Integer, nullable=False)

    status: Mapped[str] = mapped_column(String(20), default="CONFIRMED", nullable=False)
    strategy: Mapped[str] = mapped_column(String(20), nullable=False)

    # Unique idempotency key: concurrent duplicate requests with the same key hit this
    # constraint, roll back their stock decrement, and return the original order.
    idempotency_key: Mapped[str] = mapped_column(String(200), nullable=False)
    # sha256 of canonical (product_id, quantity, customer_id) — rejects reusing a key with a different payload.
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    cancelled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        CheckConstraint("quantity > 0", name="ck_orders_quantity_positive"),
        # Explicit unique index name so IntegrityError handler identifies idempotency conflicts precisely.
        # (order_number also gets an explicit unique constraint name to match migration 0001.)
        UniqueConstraint("order_number", name="orders_order_number_key"),
        Index("uq_orders_idempotency_key", "idempotency_key", unique=True),
        Index("ix_orders_product_created", "product_id", "created_at"),
    )
