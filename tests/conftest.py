from collections.abc import AsyncIterator

import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

import api.vds as vds_api
from core.db import Base
import services.outbox_worker as outbox_worker


@pytest_asyncio.fixture
async def session_factory(
    monkeypatch,
) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        poolclass=StaticPool,
    )
    factory = async_sessionmaker(
        engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)

    monkeypatch.setattr(vds_api, "get_session", factory)
    monkeypatch.setattr(outbox_worker, "get_session", factory)

    try:
        yield factory
    finally:
        await engine.dispose()
