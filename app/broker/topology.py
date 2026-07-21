"""Топология RabbitMQ - обменники, очереди, retry-цепочка и DLQ.

Декларируется одинаково и в API-процессе (публикует через outbox relay),
и в consumer'е, поэтому порядок их запуска не важен.

payments.exchange (topic) - точка входа для новых событий, слушает очередь
payments.new.

payments.retry.exchange (topic) - отложенные повторы. У каждого уровня
retry своя очередь с TTL и без потребителей; когда TTL истекает, RabbitMQ
сам дедлеттерит сообщение обратно в payments.new. Так получается задержка
без плагина delayed-message-exchange.

payments.dlx.exchange (topic) - финал для сообщений, у которых кончились
попытки, слушает очередь payments.new.dlq.
"""

from aio_pika.abc import AbstractRobustQueue, HeadersType
from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from app.core.config import settings

payments_exchange: RabbitExchange = RabbitExchange(
    settings.payments_exchange, type=ExchangeType.TOPIC, durable=True
)
retry_exchange: RabbitExchange = RabbitExchange(
    settings.payments_retry_exchange, type=ExchangeType.TOPIC, durable=True
)
dlx_exchange: RabbitExchange = RabbitExchange(
    settings.payments_dlx_exchange, type=ExchangeType.TOPIC, durable=True
)

payments_new_queue: RabbitQueue = RabbitQueue(
    settings.payments_new_queue,
    durable=True,
    routing_key=settings.payments_new_routing_key,
)
dlq_queue: RabbitQueue = RabbitQueue(
    settings.payments_dlq_queue,
    durable=True,
    routing_key=settings.payments_new_routing_key,
)


def retry_routing_key(level: int) -> str:
    """Строит routing key очереди отложенного повтора уровня ``level``.

    Args:
        level (int): номер попытки повтора (1, 2, 3, ...).

    Returns:
        str: routing key вида ``payments.new.retry.<level>``.
    """
    return f"{settings.payments_new_routing_key}.retry.{level}"


def _retry_queue_name(level: int) -> str:
    """Строит имя очереди отложенного повтора уровня ``level``.

    Args:
        level (int): номер попытки повтора (1, 2, 3, ...).

    Returns:
        str: имя очереди вида ``payments.new.retry.<level>``.
    """
    return f"{settings.payments_new_queue}.retry.{level}"


def _build_retry_queue(level: int, delay_seconds: int) -> RabbitQueue:
    """Собирает декларацию очереди отложенного повтора одного уровня.

    У очереди нет потребителей, она только держит сообщение ``delay_seconds``
    и через dead-letter возвращает его обратно в ``payments.new``.

    Args:
        level (int): номер попытки повтора (1, 2, 3, ...).
        delay_seconds (int): сколько секунд сообщение проведёт в очереди,
            прежде чем вернётся в основную очередь.

    Returns:
        RabbitQueue: незадекларированный объект очереди, готовый к передаче
        в ``_declare_and_bind``.
    """
    return RabbitQueue(
        _retry_queue_name(level),
        durable=True,
        routing_key=retry_routing_key(level),
        arguments={
            "x-message-ttl": delay_seconds * 1000,
            "x-dead-letter-exchange": settings.payments_exchange,
            "x-dead-letter-routing-key": settings.payments_new_routing_key,
        },
    )


retry_queues: list[RabbitQueue] = [
    _build_retry_queue(level, delay)
    for level, delay in enumerate(settings.retry_delays_seconds, start=1)
]
max_retry_attempts: int = len(settings.retry_delays_seconds)


async def _declare_and_bind(
    broker: RabbitBroker,
    queue: RabbitQueue,
    exchange: RabbitExchange,
    routing_key: str,
) -> AbstractRobustQueue:
    """Декларирует обменник и очередь, затем связывает их биндингом.

    Декларации в RabbitMQ идемпотентны, поэтому функцию безопасно вызывать
    из обоих процессов (API и consumer) на каждом старте.

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.
        queue (RabbitQueue): декларация очереди.
        exchange (RabbitExchange): декларация обменника, к которому
            привязывается очередь.
        routing_key (str): routing key биндинга.

    Returns:
        AbstractRobustQueue: задекларированная и связанная очередь aio-pika.
    """
    declared_exchange = await broker.declare_exchange(exchange)
    declared_queue = await broker.declare_queue(queue)
    await declared_queue.bind(declared_exchange, routing_key=routing_key)
    return declared_queue


async def declare_topology(broker: RabbitBroker) -> None:
    """Поднимает всю топологию RabbitMQ, используемую сервисом.

    Вызывается при старте API и consumer'а по отдельности, порядок
    не важен - обе стороны декларируют одно и то же.

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.
    """
    await _declare_and_bind(
        broker, payments_new_queue, payments_exchange, settings.payments_new_routing_key
    )
    await _declare_and_bind(broker, dlq_queue, dlx_exchange, settings.payments_new_routing_key)
    for level, queue in enumerate(retry_queues, start=1):
        await _declare_and_bind(broker, queue, retry_exchange, retry_routing_key(level))


async def _publish(
    broker: RabbitBroker,
    payload: dict[str, object],
    exchange: RabbitExchange,
    routing_key: str,
    headers: HeadersType | None,
) -> None:
    """Публикует одно персистентное сообщение в заданный обменник.

    Общая часть всех публикаций сервиса - отличаются они только обменником,
    routing key и заголовками.

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.
        payload (dict[str, object]): тело события о платеже.
        exchange (RabbitExchange): обменник, в который публикуется сообщение.
        routing_key (str): routing key публикации.
        headers (HeadersType | None): заголовки AMQP-сообщения.
    """
    await broker.publish(
        payload,
        exchange=exchange,
        routing_key=routing_key,
        headers=headers,
        persist=True,
    )


async def publish_new_event(
    broker: RabbitBroker, payload: dict[str, object], headers: HeadersType | None = None
) -> None:
    """Публикует свежее (ещё не обрабатывавшееся) событие о платеже.

    Вызывается из outbox relay для событий, которые ещё ни разу не
    публиковались.

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.
        payload (dict[str, object]): тело события (см.
            ``payment_service._build_outbox_payload``).
        headers (HeadersType | None): заголовки AMQP-сообщения, обычно
            включают ``x-retry-count: 0``.
    """
    await _publish(broker, payload, payments_exchange, settings.payments_new_routing_key, headers)


async def publish_for_retry(
    broker: RabbitBroker, payload: dict[str, object], level: int, headers: HeadersType
) -> None:
    """Кладёт сообщение об ошибке обработки на очередь отложенного повтора.

    После истечения TTL очереди уровня ``level`` RabbitMQ сам дедлеттерит
    сообщение обратно в ``payments.new`` - дополнительных действий для
    возврата сообщения не требуется.

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.
        payload (dict[str, object]): тело исходного события о платеже.
        level (int): номер попытки повтора (1, 2, 3, ...).
        headers (HeadersType): заголовки AMQP-сообщения, включая
            обновлённый ``x-retry-count``.
    """
    await _publish(broker, payload, retry_exchange, retry_routing_key(level), headers)


async def publish_to_dlq(
    broker: RabbitBroker, payload: dict[str, object], headers: HeadersType
) -> None:
    """Отправляет сообщение, исчерпавшее все попытки, в Dead Letter Queue.

    Args:
        broker (RabbitBroker): подключённый к RabbitMQ экземпляр брокера.
        payload (dict[str, object]): тело исходного события о платеже.
        headers (HeadersType): заголовки AMQP-сообщения с итоговым
            ``x-retry-count`` и текстом последней ошибки.
    """
    await _publish(broker, payload, dlx_exchange, settings.payments_new_routing_key, headers)
