"""Точка входа FastAPI-приложения - тут собирается роутер, жизненный цикл
(подключение к RabbitMQ и фоновый outbox relay) и обработчик ошибок.
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from faststream.rabbit import RabbitBroker

from app.api.v1.api import api_router
from app.broker.publisher import outbox_relay_loop
from app.broker.topology import declare_topology
from app.core.config import settings

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Управляет ресурсами, живущими вместе с процессом API.

    При старте подключается к RabbitMQ, поднимает топологию (не важно,
    стартовал ли уже consumer) и запускает outbox relay фоновой задачей.
    При остановке гасит relay через ``stop_event`` и закрывает соединение.

    Args:
        app (FastAPI): экземпляр приложения, передаётся фреймворком.

    Yields:
        None: управление возвращается приложению на всё время его работы.
    """
    broker = RabbitBroker(settings.rabbitmq_url)
    await broker.connect()
    await declare_topology(broker)

    stop_event = asyncio.Event()
    relay_task = asyncio.create_task(outbox_relay_loop(broker, stop_event))

    app.state.broker = broker

    try:
        yield
    finally:
        stop_event.set()
        await relay_task
        await broker.stop()


app = FastAPI(
    title=settings.app_name,
    description="Асинхронный сервис процессинга платежей",
    version="1.0.0",
    lifespan=lifespan,
)

app.include_router(api_router, prefix="/api/v1")


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Отдаёт клиенту предсказуемый 500 вместо стектрейса при любой
    непредвиденной ошибке в обработчике.

    Ожидаемые ошибки (401/404/422) сюда не долетают - их раньше разбирают
    встроенные хендлеры самого FastAPI.

    Args:
        request (Request): запрос, на котором произошла ошибка.
        exc (Exception): перехваченное исключение (уже залогировано целиком).

    Returns:
        JSONResponse: ответ 500 Internal Server Error без деталей исключения.
    """
    logger.exception("Unhandled error while processing %s %s", request.method, request.url)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Internal server error"},
    )


@app.get("/health", tags=["health"], summary="Проверка живости сервиса")
async def health() -> dict[str, str]:
    """Простой healthcheck для оркестратора и мониторинга.

    Returns:
        dict[str, str]: словарь вида ``{"status": "ok"}``.
    """
    return {"status": "ok"}
