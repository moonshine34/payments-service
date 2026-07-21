"""Единственный consumer RabbitMQ.

Обрабатывает payments.new - эмулирует шлюз, сохраняет статус, шлёт webhook.
Каждый шаг защищён от повторной обработки (status/notified_at на Payment),
поэтому ручной retry/DLQ ниже может пересчитать одно сообщение сколько
угодно раз без побочных эффектов.
"""

import logging
import uuid
from datetime import UTC, datetime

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
            payment.processed_at = datetime.now(UTC)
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
            update(Payment).where(Payment.id == payment.id).values(notified_at=datetime.now(UTC))
        )
        await session.commit()


def _parse_retry_count(message: RabbitMessage) -> int:
    """Достаёт счётчик попыток из заголовка ``x-retry-count``.

    Значение заголовка приходит из брокера и в норме всегда целое, но
    делать разбор устойчивым к мусору обязательно: при ``ack_policy=ACK_FIRST``
    сообщение подтверждается ещё до вызова обработчика, поэтому исключение
    на этом шаге не вернуло бы сообщение в очередь, а тихо потеряло бы его.
    Некорректное значение трактуется как 0 (первая попытка) и логируется.

    Args:
        message (RabbitMessage): исходное сообщение RabbitMQ.

    Returns:
        int: неотрицательное число уже выполненных попыток обработки.
    """
    raw = message.headers.get("x-retry-count", 0)
    try:
        return max(int(raw or 0), 0)
    except (TypeError, ValueError):
        logger.warning("Invalid x-retry-count header %r, treating as 0", raw)
        return 0


async def _route_failed_message(body: PaymentNewEvent, retry_count: int, exc: Exception) -> None:
    """Отправляет не обработавшееся сообщение на повтор или в DLQ.

    Выделено из обработчика, чтобы логику маршрутизации ошибок можно было
    протестировать без брокера. Сбой самой публикации не проглатывается:
    при ``ack_policy=ACK_FIRST`` сообщение уже подтверждено, поэтому
    неудачная переотправка означает его безвозвратную потерю - такой
    случай логируется на уровне CRITICAL с исходной ошибкой обработки,
    после чего исключение пробрасывается дальше.

    Args:
        body (PaymentNewEvent): тело исходного события о платеже.
        retry_count (int): сколько попыток обработки уже было выполнено.
        exc (Exception): ошибка обработки, из-за которой запускается повтор.

    Raises:
        Exception: если переотправить сообщение в retry-очередь или DLQ
            не удалось (например, брокер недоступен).
    """
    next_attempt = retry_count + 1
    headers: HeadersType = {
        "x-retry-count": next_attempt,
        "x-last-error": str(exc)[:1024],
    }
    payload = body.model_dump(mode="json")
    to_dlq = next_attempt > max_retry_attempts

    try:
        if to_dlq:
            logger.error(
                "Payment %s exhausted %d retries, routing to DLQ: %s",
                body.payment_id,
                max_retry_attempts,
                exc,
            )
            await publish_to_dlq(broker, payload, headers)
        else:
            logger.warning(
                "Processing payment %s failed (attempt %d/%d): %s",
                body.payment_id,
                next_attempt,
                max_retry_attempts + 1,
                exc,
            )
            await publish_for_retry(broker, payload, next_attempt, headers)
    except Exception as publish_exc:
        logger.critical(
            "Failed to route payment %s to %s after processing error %r; message "
            "was already acknowledged (ACK_FIRST) and is now LOST",
            body.payment_id,
            "DLQ" if to_dlq else f"retry level {next_attempt}",
            exc,
            exc_info=publish_exc,
        )
        raise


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
    retry_count = _parse_retry_count(message)

    try:
        payment = await _run_gateway_and_persist(body.payment_id)
        await _notify_webhook(payment)
    except Exception as exc:  # noqa: BLE001 - любая ошибка тут уходит в retry/DLQ
        await _route_failed_message(body, retry_count, exc)
