"""Seed demo flash-sale product safely under multiple concurrent processes/workers."""

from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.database import SessionLocal
from app.models import Product


def seed_demo_product() -> None:
    """Atomic idempotent seed: ON CONFLICT DO NOTHING prevents startup races when N Uvicorn
    workers (or multiple replicas) boot simultaneously and all try to seed at once."""
    with SessionLocal() as session:
        session.execute(
            pg_insert(Product)
            .values(
                sku="FLASH-SNEAKER-01",
                name="Limited Edition Flash-Sale Sneaker",
                price_cents=8999,
                stock=100,
            )
            .on_conflict_do_nothing(index_elements=["sku"])
        )
        session.commit()
