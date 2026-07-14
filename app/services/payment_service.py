"""Создание и чтение платежей.

create_payment - единственное место, где строка payments и связанная с ней
строка outbox_events создаются вместе, в одной транзакции. Это и есть
транзакционный outbox (публикацию делает app/broker/publisher.py).
"""

import uuid

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.models import OutboxEvent, Payment, PaymentStatus
from app.schemas import PaymentCreateRequest


async def get_payment_by_idempotency_key(
    session: AsyncSession, idempotency_key: str
) -> Payment | None:
    """Ищет платёж по ключу идемпотентности.

    Args:
        session (AsyncSession): активная сессия БД.
        idempotency_key (str): значение заголовка ``Idempotency-Key``.

    Returns:
        Payment | None: найденный платёж или ``None``, если такого ключа
        ещё не было.
    """
    result = await session.execute(
        select(Payment).where(Payment.idempotency_key == idempotency_key)
    )
    return result.scalar_one_or_none()


async def get_payment(session: AsyncSession, payment_id: uuid.UUID) -> Payment | None:
    """Ищет платёж по его идентификатору.

    Args:
        session (AsyncSession): активная сессия БД.
        payment_id (uuid.UUID): идентификатор платежа.

    Returns:
        Payment | None: найденный платёж или ``None``, если он не существует.
    """
    result = await session.execute(select(Payment).where(Payment.id == payment_id))
    return result.scalar_one_or_none()


def _build_outbox_payload(payment: Payment) -> dict[str, str]:
    """Собирает тело события ``payment.created`` для публикации в брокер.

    Полезная нагрузка минимальна: consumer всё равно сходит в БД за
    актуальным состоянием по ``payment_id``, а не доверяет данным из
    самого сообщения.

    Args:
        payment (Payment): только что созданный платёж.

    Returns:
        dict[str, str]: JSON-совместимый словарь для колонки ``payload``
        outbox-события.
    """
    return {
        "payment_id": str(payment.id),
        "idempotency_key": payment.idempotency_key,
        "amount": str(payment.amount),
        "currency": payment.currency.value,
        "webhook_url": payment.webhook_url,
    }


async def create_payment(
    session: AsyncSession, idempotency_key: str, data: PaymentCreateRequest
) -> tuple[Payment, bool]:
    """Создаёт платёж и его outbox-событие одной транзакцией.

    Args:
        session (AsyncSession): активная сессия БД.
        idempotency_key (str): значение заголовка ``Idempotency-Key``.
        data (PaymentCreateRequest): тело запроса на создание платежа.

    Returns:
        tuple[Payment, bool]: пара ``(payment, created)``. ``created=False``
        значит платёж с таким ``idempotency_key`` уже существовал и был
        просто возвращён - вызывающий код не должен создавать дубликат.
    """
    existing = await get_payment_by_idempotency_key(session, idempotency_key)
    if existing is not None:
        return existing, False

    payment = Payment(
        idempotency_key=idempotency_key,
        amount=data.amount,
        currency=data.currency,
        description=data.description,
        payment_metadata=data.metadata,
        webhook_url=str(data.webhook_url),
        status=PaymentStatus.PENDING,
    )
    session.add(payment)

    try:
        await session.flush()
    except IntegrityError:
        # конкурентный запрос с тем же ключом успел вставить строку первым
        await session.rollback()
        existing = await get_payment_by_idempotency_key(session, idempotency_key)
        if existing is not None:
            return existing, False
        raise

    session.add(
        OutboxEvent(
            aggregate_type="payment",
            aggregate_id=payment.id,
            event_type="payment.created",
            routing_key=settings.payments_new_routing_key,
            payload=_build_outbox_payload(payment),
        )
    )
    await session.commit()

    return payment, True
