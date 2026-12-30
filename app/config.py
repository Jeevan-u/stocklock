from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "StockLock"
    database_url: str = "postgresql+psycopg://stocklock:stocklock@localhost:5433/stocklock"

    # Connection pool per Uvicorn process. With 4 workers, pool_size=10 + max_overflow=10 gives
    # at most 4 * 20 = 80 simultaneous DB connections — safely under Postgres's default
    # max_connections=100 (leaving headroom for psql, migrations, and admin tooling).
    db_pool_size: int = 10
    db_max_overflow: int = 10

    # Optimistic locking retry budget under contention (with jittered backoff between attempts)
    optimistic_max_retries: int = 40

    # Educational-only `naive` strategy: simulated handler work between SELECT and UPDATE
    # (in real web apps: JSON serialization, business validation, downstream calls) so the
    # read-modify-write race window reliably reproduces on fast localhost hardware.
    naive_race_window_ms: float = 5.0


settings = Settings()
