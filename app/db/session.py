"""Асинхронный движок и фабрика сессий SQLAlchemy.

Один engine на процесс, используется и HTTP-хендлерами, и фоновыми
задачами (outbox relay в API, consumer в воркере).
"""

from collections.abc import AsyncIterator

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import settings

engine: AsyncEngine = create_async_engine(
    settings.database_url,
    echo=settings.db_echo,
    pool_pre_ping=True,
)

# expire_on_commit=False, иначе за атрибутами для ответа/webhook пришлось бы
# лишний раз лезть в БД после каждого commit
async_session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
    bind=engine,
    expire_on_commit=False,
    autoflush=False,
)


async def get_session() -> AsyncIterator[AsyncSession]:
    """Отдаёт зависимости FastAPI одну сессию БД на время запроса.

    Yields:
        AsyncSession: активная асинхронная сессия SQLAlchemy, закрывается
        автоматически по завершении запроса.
    """
    async with async_session_factory() as session:
        yield session
