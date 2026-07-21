"""Тесты маршрутизации ошибок обработки в consumer'е.

Проверяют, что сбои не проглатываются: некорректный ``x-retry-count``
не роняет обработчик (иначе при ACK_FIRST сообщение потерялось бы), а
неудачная переотправка в retry/DLQ пробрасывается наверх, а не тонет.
Брокер не нужен - публикующие функции подменяются.
"""

import logging
import uuid

import pytest

from app.worker import consumer
from app.worker.consumer import (
    PaymentNewEvent,
    _parse_retry_count,
    _route_failed_message,
    max_retry_attempts,
)


class _FakeMessage:
    def __init__(self, headers: dict[str, object]) -> None:
        self.headers = headers


def _event() -> PaymentNewEvent:
    return PaymentNewEvent(
        payment_id=uuid.uuid4(),
        idempotency_key="k",
        amount="10.00",
        currency="USD",
        webhook_url="https://example.com/webhook",
    )


def test_parse_retry_count_valid() -> None:
    assert _parse_retry_count(_FakeMessage({"x-retry-count": 2})) == 2


def test_parse_retry_count_missing_defaults_to_zero() -> None:
    assert _parse_retry_count(_FakeMessage({})) == 0


def test_parse_retry_count_garbage_defaults_to_zero() -> None:
    assert _parse_retry_count(_FakeMessage({"x-retry-count": "not-a-number"})) == 0


async def test_route_failed_message_goes_to_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    retry_calls: list[int] = []
    dlq_calls: list[object] = []

    async def fake_retry(broker: object, payload: object, level: int, headers: object) -> None:
        retry_calls.append(level)

    async def fake_dlq(broker: object, payload: object, headers: object) -> None:
        dlq_calls.append(payload)

    monkeypatch.setattr(consumer, "publish_for_retry", fake_retry)
    monkeypatch.setattr(consumer, "publish_to_dlq", fake_dlq)

    await _route_failed_message(_event(), retry_count=0, exc=RuntimeError("boom"))

    assert retry_calls == [1]
    assert dlq_calls == []


async def test_route_failed_message_goes_to_dlq_after_max(monkeypatch: pytest.MonkeyPatch) -> None:
    retry_calls: list[int] = []
    dlq_calls: list[object] = []

    async def fake_retry(broker: object, payload: object, level: int, headers: object) -> None:
        retry_calls.append(level)

    async def fake_dlq(broker: object, payload: object, headers: object) -> None:
        dlq_calls.append(payload)

    monkeypatch.setattr(consumer, "publish_for_retry", fake_retry)
    monkeypatch.setattr(consumer, "publish_to_dlq", fake_dlq)

    await _route_failed_message(_event(), retry_count=max_retry_attempts, exc=RuntimeError("boom"))

    assert retry_calls == []
    assert len(dlq_calls) == 1


async def test_route_failed_message_reraises_publish_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def failing_retry(broker: object, payload: object, level: int, headers: object) -> None:
        raise ConnectionError("broker down")

    monkeypatch.setattr(consumer, "publish_for_retry", failing_retry)

    with caplog.at_level(logging.CRITICAL), pytest.raises(ConnectionError):
        await _route_failed_message(_event(), retry_count=0, exc=RuntimeError("boom"))

    assert any(record.levelno == logging.CRITICAL for record in caplog.records)
