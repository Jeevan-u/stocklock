from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.routers import orders, products
from app.seed import seed_demo_product


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Idempotent (ON CONFLICT DO NOTHING) -> safe even with multiple concurrent Uvicorn workers.
    seed_demo_product()
    yield


app = FastAPI(
    title="StockLock — Concurrency-Safe Flash-Sale & Order Engine",
    description=(
        "Flash-sale order engine with pluggable PostgreSQL concurrency strategies "
        "(atomic conditional update, pessimistic FOR UPDATE, optimistic version CAS, and naive baseline), "
        "strict idempotency keys, and race-safe stock-restoring cancellations."
    ),
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(products.router)
app.include_router(orders.router)


@app.exception_handler(SQLAlchemyError)
async def sqlalchemy_exception_handler(request: Request, exc: SQLAlchemyError) -> JSONResponse:
    """Never drop client TCP connections on transient DB errors (e.g. pool timeout).

    Return an explicit retryable 503 + Retry-After so clients can back off cleanly.
    """
    return JSONResponse(
        status_code=503,
        content={"detail": "Database temporarily busy; please retry shortly"},
        headers={"Retry-After": "1"},
    )


@app.get("/health", tags=["ops"])
def health() -> dict[str, str]:
    return {"status": "ok"}
