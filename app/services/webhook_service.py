"""Доставка webhook с быстрым внутренним retry.

Это отдельный уровень от retry на уровне очереди RabbitMQ (см.
app/worker/consumer.py), тут сглаживаются короткие сетевые сбои в рамках
одной попытки обработки сообщения. Если и так не получилось, исключение
летит наверх и всё сообщение уходит на отложенный повтор через очередь.
"""

import logging

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from app.core.config import settings
from app.core.ssrf import WebhookURLNotAllowedError, check_url_resolved

logger = logging.getLogger(__name__)


class WebhookDeliveryError(Exception):
    """Webhook не доставлен после всех внутренних попыток."""


@retry(
    reraise=True,
    stop=stop_after_attempt(settings.webhook_max_attempts),
    wait=wait_exponential(multiplier=settings.webhook_retry_base_delay_seconds, min=1, max=30),
    retry=retry_if_exception_type((httpx.TransportError, httpx.HTTPStatusError)),
)
async def _post_webhook(client: httpx.AsyncClient, url: str, payload: dict[str, object]) -> None:
    """Отправляет один HTTP POST с автоматическим повтором tenacity.

    Повторяется только при сетевых ошибках и ошибочных HTTP-статусах;
    число попыток и базовая задержка берутся из
    ``settings.webhook_max_attempts`` и
    ``settings.webhook_retry_base_delay_seconds``.

    Args:
        client (httpx.AsyncClient): переиспользуемый HTTP-клиент.
        url (str): адрес webhook получателя.
        payload (dict[str, object]): тело уведомления.

    Raises:
        httpx.TransportError: при сетевой ошибке после исчерпания попыток.
        httpx.HTTPStatusError: при HTTP-ошибке после исчерпания попыток.
    """
    response = await client.post(url, json=payload, timeout=settings.webhook_timeout_seconds)
    response.raise_for_status()


async def send_webhook(url: str, payload: dict[str, object]) -> None:
    """Доставляет клиенту уведомление о результате обработки платежа.

    Args:
        url (str): ``webhook_url``, указанный клиентом при создании платежа.
        payload (dict[str, object]): тело уведомления (статус платежа и
            сопутствующие поля).

    Raises:
        WebhookDeliveryError: если доставить уведомление не удалось даже
            после всех внутренних попыток ``_post_webhook``.
    """
    try:
        await check_url_resolved(url)
    except WebhookURLNotAllowedError as exc:
        logger.warning("Отклонён webhook на недопустимый адрес %s: %s", url, exc)
        raise WebhookDeliveryError(f"Refusing to deliver webhook to {url}: {exc}") from exc

    async with httpx.AsyncClient() as client:
        try:
            await _post_webhook(client, url, payload)
        except (httpx.TransportError, httpx.HTTPStatusError) as exc:
            logger.warning("Не удалось доставить webhook на %s: %s", url, exc)
            raise WebhookDeliveryError(f"Failed to deliver webhook to {url}: {exc}") from exc
