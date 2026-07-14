"""Общие fixtures. Тесты HTTP-слоя поднимают отдельное мини-приложение
(только роутер v1, без lifespan основного приложения) и подменяют сессию
БД на SQLite in-memory, чтобы не требовать настоящих Postgres/RabbitMQ.
"""

import os
from collections.abc import AsyncIterator

# должно быть выставлено до первого импорта app.core.config
os.environ.setdefault("API_KEY", "test-api-key")
os.environ.setdefault("DATABASE_URL", "sqlite+aiosqlite:///:memory:")
os.environ.setdefault("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")

import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.api.v1.api import api_router
from app.db import Base, get_session


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Создаёт изолированную БД SQLite в памяти на один тест.

    ``StaticPool`` держит одно соединение на весь движок, иначе каждое
    новое соединение aiosqlite открывало бы отдельную пустую in-memory базу.

    Yields:
        async_sessionmaker[AsyncSession]: фабрика сессий, привязанная
        к временной БД.
    """
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def client(
    session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[AsyncClient]:
    """Поднимает HTTP-клиент поверх мини-приложения с подменённой БД.

    Args:
        session_factory (async_sessionmaker[AsyncSession]): фабрика сессий
            из fixture ``session_factory``.

    Yields:
        AsyncClient: асинхронный HTTP-клиент, готовый к вызовам
        ``/api/v1/...``.
    """
    app = FastAPI()
    app.include_router(api_router, prefix="/api/v1")

    async def _override_get_session() -> AsyncIterator[AsyncSession]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_session] = _override_get_session

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
