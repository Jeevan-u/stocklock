from fastapi import APIRouter, Depends, Header, HTTPException, Query, Response, status
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.database import get_db
from app.models import Order
from app.orders import (
    ContentionTimeoutError,
    IdempotencyConflictError,
    InsufficientStockError,
    OrderNotFoundError,
    ProductNotFoundError,
    cancel_order,
    place_order,
)
from app.schemas import OrderCreate, OrderResponse, StrategyName

router = APIRouter(prefix="/api/v1/orders", tags=["orders"])


def _not_found_or_conflict(exc: Exception) -> HTTPException:
    if isinstance(exc, ProductNotFoundError):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, InsufficientStockError):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, IdempotencyConflictError):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, ContentionTimeoutError):
        return HTTPException(
            status_code=503,
            detail=str(exc),
            headers={"Retry-After": "1"},
        )
    return HTTPException(status_code=500, detail="Internal order processing error")


@router.post("", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
def create_order(
    payload: OrderCreate,
    response: Response,
    strategy: StrategyName = Query(
        default="atomic",
        description="Concurrency strategy: atomic (default), pessimistic, optimistic, or naive (unsafe demo).",
    ),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=200),
) -> OrderResponse:
    try:
        result = place_order(
            product_id=payload.product_id,
            quantity=payload.quantity,
            customer_id=payload.customer_id,
            idempotency_key=idempotency_key,
            strategy=strategy,
        )
    except (ProductNotFoundError, InsufficientStockError, IdempotencyConflictError, ContentionTimeoutError) as exc:
        raise _not_found_or_conflict(exc) from exc

    # Replay of an already-created order -> HTTP 200 OK (not a second 201 creation),
    # with explicit headers clients can inspect.
    if result.replayed:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotent-Replay"] = "true"
    else:
        response.headers["Idempotent-Replay"] = "false"
    response.headers["X-Concurrency-Strategy"] = result.strategy

    return OrderResponse(
        id=result.id,
        order_number=result.order_number,
        product_id=result.product_id,
        customer_id=result.customer_id,
        quantity=result.quantity,
        unit_price_cents=result.unit_price_cents,
        total_price_cents=result.total_price_cents,
        status=result.status,
        strategy=result.strategy,
        idempotency_key=result.idempotency_key,
        created_at=result.created_at,
        cancelled_at=result.cancelled_at,
    )


@router.get("", response_model=list[OrderResponse])
def list_orders(
    product_id: int | None = Query(default=None, gt=0),
    limit: int = Query(default=100, ge=1, le=1000),
    db: Session = Depends(get_db),
) -> list[Order]:
    stmt = select(Order).order_by(Order.id.desc()).limit(limit)
    if product_id is not None:
        stmt = select(Order).where(Order.product_id == product_id).order_by(Order.id.desc()).limit(limit)
    return list(db.scalars(stmt).all())


@router.get("/{order_id}", response_model=OrderResponse)
def get_order(order_id: int, db: Session = Depends(get_db)) -> Order:
    order = db.get(Order, order_id)
    if order is None:
        raise HTTPException(status_code=404, detail="Order not found")
    return order


@router.post("/{order_id}/cancel", response_model=OrderResponse)
def cancel_order_endpoint(order_id: int, response: Response) -> OrderResponse:
    try:
        result, newly_cancelled = cancel_order(order_id)
    except OrderNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    if not newly_cancelled:
        # Idempotent cancel: already cancelled previously -> 200 OK, stock NOT restored twice
        response.headers["Already-Cancelled"] = "true"
    else:
        response.headers["Already-Cancelled"] = "false"

    return OrderResponse(
        id=result.id,
        order_number=result.order_number,
        product_id=result.product_id,
        customer_id=result.customer_id,
        quantity=result.quantity,
        unit_price_cents=result.unit_price_cents,
        total_price_cents=result.total_price_cents,
        status=result.status,
        strategy=result.strategy,
        idempotency_key=result.idempotency_key,
        created_at=result.created_at,
        cancelled_at=result.cancelled_at,
    )
