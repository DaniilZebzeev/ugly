"""Asynchronous SQLAlchemy engine and session lifecycle."""

from importlib import import_module

from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import declarative_base

from core.config import DATABASE_URL

Base = declarative_base()
engine = create_async_engine(DATABASE_URL)
SessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


def get_session() -> AsyncSession:
    """Return a new session; its caller owns the session lifecycle."""

    return SessionLocal()


async def init_db() -> None:
    """Import all mappings and create any tables that do not exist yet."""

    # Models import ``Base`` from this module, so they must be loaded only after
    # it has been created. Importing modules repeatedly is safe and inexpensive.
    import_module("models.vds")
    import_module("models.outbox")

    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)


async def close_db() -> None:
    """Release pooled connections. Calling this more than once is safe."""

    await engine.dispose()
