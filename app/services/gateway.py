"""Эмуляция внешнего платёжного шлюза - реального провайдера тут нет."""

import asyncio
import random

from app.core.config import settings


class GatewayDeclinedError(Exception):
    """Шлюз отклонил платёж. Это нормальный бизнес-исход, не техническая
    ошибка - consumer ловит это исключение и просто ставит статус failed,
    без повторной обработки сообщения."""


async def process_payment() -> None:
    """Имитирует вызов платёжного шлюза.

    Занимает от ``settings.gateway_min_delay_seconds`` до
    ``settings.gateway_max_delay_seconds`` секунд (по умолчанию 2-5 сек)
    и с вероятностью ``settings.gateway_success_rate`` завершается успешно
    (по умолчанию 90% успех / 10% отказ).

    Raises:
        GatewayDeclinedError: если эмулированный шлюз отклонил платёж.
    """
    delay = random.uniform(settings.gateway_min_delay_seconds, settings.gateway_max_delay_seconds)
    await asyncio.sleep(delay)
    if random.random() > settings.gateway_success_rate:
        raise GatewayDeclinedError("Payment gateway declined the transaction")
