"""Outbox relay - публикующая половина транзакционного outbox.

Фоновая задача внутри API-процесса. HTTP-обработчик в RabbitMQ не ходит,
только пишет в Postgres (платёж + outbox-строку, одной транзакцией). Этот
цикл подбирает неопубликованные строки и шлёт их в брокер, так что падение
RabbitMQ просто задерживает доставку, а не теряет событие.
"""

import asyncio
import logging
from contextlib import suppress

from faststream.rabbit import RabbitBroker
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker.topology import publish_new_event
from app.core.config import settings
from app.core.utils import truncate_error, utcnow
from app.db import async_session_factory
from app.models import OutboxEvent

logger = logging.getLogger(__name__)


async def _fetch_unpublished_batch(session: AsyncSession) -> list[OutboxEvent]:
    """Выбирает очередную пачку неопубликованных outbox-событий.

    Использует ``SELECT ... FOR UPDATE SKIP LOCKED``, поэтому безопасно
    вызывать из нескольких реплик API одновременно - строки, занятые
    другой репликой, просто пропускаются, а не блокируют выборку.

    Args:
        session (AsyncSession): активная сессия БД.

    Returns:
        list[OutboxEvent]: события с ``published_at IS NULL``, не более
        ``settings.outbox_batch_size`` штук, отсортированные по времени
        создания.
    """
    result = await session.execute(
        select(OutboxEvent)
        .where(OutboxEvent.published_at.is_(None))
        .order_by(OutboxEvent.created_at)
        .limit(settings.outbox_batch_size)
        .with_for_update(skip_locked=True)
    )
    return list(result.scalars().all())


async def _relay_once(broker: RabbitBroker) -> int:
    """Выполняет одну итерацию outbox relay: забирает пачку и публикует её.

    Ошибка публикации отдельного события не прерывает обработку остальных
    событий пачки - она фиксируется в полях ``attempts``/``last_error``
    этого события, и оно будет повторно подобрано на следующей итерации.

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.

    Returns:
        int: количество событий, обработанных за эту итерацию (0, если
        публиковать было нечего).
    """
    async with async_session_factory() as session:
        events = await _fetch_unpublished_batch(session)
        if not events:
            return 0

        for event in events:
            try:
                await publish_new_event(
                    broker,
                    event.payload,
                    headers={"x-retry-count": 0, "x-event-id": str(event.id)},
                )
            except Exception as exc:  # noqa: BLE001 - брокер мог отвалиться, опрос продолжается
                event.attempts += 1
                event.last_error = truncate_error(exc)
                logger.warning(
                    "Failed to publish outbox event %s (attempt %d): %s",
                    event.id,
                    event.attempts,
                    exc,
                )
            else:
                event.published_at = utcnow()

        await session.commit()
        return len(events)


async def outbox_relay_loop(broker: RabbitBroker, stop_event: asyncio.Event) -> None:
    """Крутит бесконечный цикл опроса и публикации outbox-событий.

    Работает, пока не будет установлен ``stop_event`` - это происходит
    при штатной остановке API-процесса (см. ``app.main.lifespan``).

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.
        stop_event (asyncio.Event): событие для остановки цикла снаружи.
    """
    logger.info(
        "Outbox relay started (poll interval=%.2fs)",
        settings.outbox_poll_interval_seconds,
    )
    while not stop_event.is_set():
        try:
            await _relay_once(broker)
        except Exception:  # noqa: BLE001 - одна плохая итерация не должна убивать цикл
            logger.exception("Outbox relay iteration failed")

        with suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=settings.outbox_poll_interval_seconds)
    logger.info("Outbox relay stopped")
