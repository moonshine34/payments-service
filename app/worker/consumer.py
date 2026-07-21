"""Единственный consumer RabbitMQ.

Обрабатывает payments.new - эмулирует шлюз, сохраняет статус, шлёт webhook.
Каждый шаг защищён от повторной обработки (status/notified_at на Payment),
поэтому ручной retry/DLQ ниже может пересчитать одно сообщение сколько
угодно раз без побочных эффектов.
"""

import logging
import uuid

from aio_pika.abc import HeadersType
from faststream import FastStream
from faststream.middlewares.acknowledgement.config import AckPolicy
from faststream.rabbit import RabbitBroker
from faststream.rabbit.annotations import RabbitMessage
from pydantic import BaseModel
from sqlalchemy import update

from app.broker.topology import (
    declare_topology,
    max_retry_attempts,
    payments_exchange,
    payments_new_queue,
    publish_for_retry,
    publish_to_dlq,
)
from app.core.config import settings
from app.core.utils import truncate_error, utcnow
from app.db import async_session_factory
from app.models import Payment, PaymentStatus
from app.services.gateway import GatewayDeclinedError, process_payment
from app.services.webhook_service import send_webhook

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

broker: RabbitBroker = RabbitBroker(settings.rabbitmq_url)
app: FastStream = FastStream(broker)


class PaymentNewEvent(BaseModel):
    """Сообщение из очереди payments.new. payment_id - основное поле,
    остальное дублируется только для логов, решения принимаются по БД."""

    payment_id: uuid.UUID
    idempotency_key: str
    amount: str
    currency: str
    webhook_url: str


@app.after_startup
async def _after_startup() -> None:
    """Поднимает топологию RabbitMQ после подключения брокера.

    Именно ``after_startup``, а не ``on_startup``: последний срабатывает
    до ``broker.connect()``, когда канала для деклараций ещё нет.
    """
    await declare_topology(broker)
    logger.info("Consumer topology ready, waiting for messages")


async def _run_gateway_and_persist(payment_id: uuid.UUID) -> Payment:
    """Выполняет эмуляцию шлюза и пишет результат, но только один раз.

    Если статус платежа уже не ``pending``, значит это повтор доставки
    сообщения после того, как шаг уже отработал - шлюз повторно не
    вызывается, возвращается уже сохранённый результат.

    Args:
        payment_id (uuid.UUID): идентификатор платежа из тела сообщения.

    Returns:
        Payment: платёж в актуальном состоянии (со статусом, отличным
        от ``pending``, после выполнения функции).

    Raises:
        LookupError: если платёж с таким ``payment_id`` не найден в БД -
            не должно происходить в норме, так как платёж и outbox-событие
            создаются одной транзакцией.
    """
    async with async_session_factory() as session:
        payment = await session.get(Payment, payment_id)
        if payment is None:
            raise LookupError(f"Payment {payment_id} not found")

        if payment.status == PaymentStatus.PENDING:
            try:
                await process_payment()
            except GatewayDeclinedError as exc:
                payment.status = PaymentStatus.FAILED
                payment.error_message = str(exc)
            else:
                payment.status = PaymentStatus.SUCCEEDED
            payment.processed_at = utcnow()
            await session.commit()
            await session.refresh(payment)

        return payment


async def _notify_webhook(payment: Payment) -> None:
    """Доставляет webhook клиенту один раз (проверка по ``notified_at``).

    Args:
        payment (Payment): платёж в его текущем (уже финальном) состоянии.

    Raises:
        WebhookDeliveryError: если доставить webhook не удалось даже
            после внутренних попыток ``webhook_service.send_webhook`` -
            тогда всё сообщение будет отправлено на отложенный повтор
            вызывающим кодом.
    """
    if payment.notified_at is not None:
        return

    payload: dict[str, object] = {
        "payment_id": str(payment.id),
        "status": payment.status.value,
        "amount": str(payment.amount),
        "currency": payment.currency.value,
        "processed_at": (payment.processed_at.isoformat() if payment.processed_at else None),
        "error_message": payment.error_message,
    }
    await send_webhook(payment.webhook_url, payload)

    async with async_session_factory() as session:
        await session.execute(
            update(Payment).where(Payment.id == payment.id).values(notified_at=utcnow())
        )
        await session.commit()


@broker.subscriber(
    payments_new_queue,
    exchange=payments_exchange,
    ack_policy=AckPolicy.ACK_FIRST,
)
async def handle_payment_new(body: PaymentNewEvent, message: RabbitMessage) -> None:
    """Обрабатывает одно сообщение из очереди payments.new.

    ``ack_policy=ACK_FIRST`` означает подтверждение сообщения сразу при
    получении - брокер вообще не участвует в retry, этим полностью
    занимается код этой функции. Обычный ``nack``/``requeue`` не даёт
    управлять задержкой между попытками и не поддерживает backoff,
    поэтому маршрутизация в retry-очереди и DLQ сделана вручную.

    При любой ошибке на шагах обработки (эмуляция шлюза, сохранение
    статуса, доставка webhook) сообщение публикуется заново с увеличенным
    счётчиком ``x-retry-count``: либо на следующий уровень отложенного
    повтора, либо (после исчерпания ``max_retry_attempts`` попыток) в
    Dead Letter Queue.

    Args:
        body (PaymentNewEvent): разобранное и провалидированное тело
            сообщения.
        message (RabbitMessage): исходное сообщение RabbitMQ, используется
            только ради заголовка ``x-retry-count``.
    """
    retry_count = int(message.headers.get("x-retry-count", 0) or 0)

    try:
        payment = await _run_gateway_and_persist(body.payment_id)
        await _notify_webhook(payment)
    except Exception as exc:  # noqa: BLE001 - любая ошибка тут уходит в retry/DLQ
        next_attempt = retry_count + 1
        headers: HeadersType = {
            "x-retry-count": next_attempt,
            "x-last-error": truncate_error(exc),
        }

        if next_attempt > max_retry_attempts:
            logger.error(
                "Payment %s exhausted %d retries, routing to DLQ: %s",
                body.payment_id,
                max_retry_attempts,
                exc,
            )
            await publish_to_dlq(broker, body.model_dump(mode="json"), headers)
        else:
            logger.warning(
                "Processing payment %s failed (attempt %d/%d): %s",
                body.payment_id,
                next_attempt,
                max_retry_attempts + 1,
                exc,
            )
            await publish_for_retry(broker, body.model_dump(mode="json"), next_attempt, headers)
