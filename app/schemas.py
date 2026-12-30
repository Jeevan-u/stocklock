from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

StrategyName = Literal["atomic", "pessimistic", "optimistic", "naive"]


class ProductCreate(BaseModel):
    sku: str = Field(..., min_length=1, max_length=64)
    name: str = Field(..., min_length=1, max_length=200)
    price_cents: int = Field(..., ge=0, le=100_000_000)
    stock: int = Field(..., ge=0, le=100_000_000)


class ProductResponse(BaseModel):
    id: int
    sku: str
    name: str
    price_cents: int
    stock: int
    version: int
    created_at: datetime


class OrderCreate(BaseModel):
    product_id: int = Field(..., gt=0)
    quantity: int = Field(..., gt=0, le=1000)
    customer_id: str = Field(..., min_length=1, max_length=100)


class OrderResponse(BaseModel):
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
