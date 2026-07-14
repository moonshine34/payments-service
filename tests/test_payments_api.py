"""Тесты HTTP-слоя: авторизация, идемпотентность, валидация, чтение.

Брокерная часть (app/broker, app/worker) тут не проверяется, для неё
нужен настоящий RabbitMQ - проверено вручную через docker compose up и
RabbitMQ Management UI.
"""

from httpx import AsyncClient

from app.core.config import settings

VALID_HEADERS: dict[str, str] = {"X-API-Key": settings.api_key}

PAYLOAD: dict[str, object] = {
    "amount": "42.00",
    "currency": "USD",
    "description": "order #1",
    "metadata": {"foo": "bar"},
    "webhook_url": "https://example.com/webhook",
}


async def test_requires_api_key(client: AsyncClient) -> None:
    """Запрос без заголовка X-API-Key отклоняется с 401.

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
    """
    resp = await client.post("/api/v1/payments", json=PAYLOAD, headers={"Idempotency-Key": "k1"})
    assert resp.status_code == 401


async def test_requires_idempotency_key_header(client: AsyncClient) -> None:
    """Запрос без заголовка Idempotency-Key отклоняется с 422.

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
    """
    resp = await client.post("/api/v1/payments", json=PAYLOAD, headers=VALID_HEADERS)
    assert resp.status_code == 422


async def test_create_and_get_payment(client: AsyncClient) -> None:
    """Созданный платёж можно прочитать через GET по его payment_id.

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
    """
    headers = {**VALID_HEADERS, "Idempotency-Key": "order-1"}
    resp = await client.post("/api/v1/payments", json=PAYLOAD, headers=headers)
    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "pending"
    assert "payment_id" in body and "created_at" in body

    payment_id = body["payment_id"]
    resp2 = await client.get(f"/api/v1/payments/{payment_id}", headers=VALID_HEADERS)
    assert resp2.status_code == 200
    detail = resp2.json()
    assert detail["amount"] == "42.00"
    assert detail["currency"] == "USD"
    assert detail["metadata"] == {"foo": "bar"}
    assert detail["status"] == "pending"


async def test_idempotent_create_returns_same_payment(client: AsyncClient) -> None:
    """Повторный запрос с тем же Idempotency-Key не создаёт дубликат.

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
    """
    headers = {**VALID_HEADERS, "Idempotency-Key": "order-2"}
    resp1 = await client.post("/api/v1/payments", json=PAYLOAD, headers=headers)
    resp2 = await client.post("/api/v1/payments", json=PAYLOAD, headers=headers)
    assert resp1.status_code == 202
    assert resp2.status_code == 202
    assert resp1.json()["payment_id"] == resp2.json()["payment_id"]


async def test_get_unknown_payment_returns_404(client: AsyncClient) -> None:
    """Запрос несуществующего платежа отвечает 404.

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
    """
    resp = await client.get(
        "/api/v1/payments/00000000-0000-0000-0000-000000000000",
        headers=VALID_HEADERS,
    )
    assert resp.status_code == 404


async def test_invalid_amount_rejected(client: AsyncClient) -> None:
    """Неположительная сумма платежа отклоняется валидацией Pydantic (422).

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
    """
    headers = {**VALID_HEADERS, "Idempotency-Key": "order-3"}
    bad_payload = {**PAYLOAD, "amount": "-5.00"}
    resp = await client.post("/api/v1/payments", json=bad_payload, headers=headers)
    assert resp.status_code == 422
