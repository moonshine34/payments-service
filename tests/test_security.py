"""Регрессионные тесты защитных механизмов: SSRF в webhook_url и
запрет небезопасного API_KEY.
"""

import pytest
from httpx import AsyncClient
from pydantic import ValidationError

from app.core.config import Settings, settings

VALID_HEADERS: dict[str, str] = {"X-API-Key": settings.api_key}

BASE_PAYLOAD: dict[str, object] = {
    "amount": "10.00",
    "currency": "USD",
    "description": "ssrf check",
    "metadata": None,
}


@pytest.mark.parametrize(
    "webhook_url",
    [
        "http://127.0.0.1/webhook",
        "http://localhost/webhook",
        "http://169.254.169.254/latest/meta-data",  # облачный metadata-эндпоинт
        "http://10.0.0.5/webhook",
        "http://192.168.1.10/webhook",
        "http://[::1]/webhook",
        "ftp://example.com/webhook",  # недопустимая схема
    ],
)
async def test_ssrf_webhook_url_rejected(client: AsyncClient, webhook_url: str) -> None:
    """webhook_url на внутренний адрес или с чужой схемой отклоняется (422).

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
        webhook_url (str): проверяемый недопустимый адрес.
    """
    headers = {**VALID_HEADERS, "Idempotency-Key": f"ssrf-{webhook_url}"}
    payload = {**BASE_PAYLOAD, "webhook_url": webhook_url}
    resp = await client.post("/api/v1/payments", json=payload, headers=headers)
    assert resp.status_code == 422


async def test_public_webhook_url_accepted(client: AsyncClient) -> None:
    """Публичный webhook_url по-прежнему принимается.

    Args:
        client (AsyncClient): HTTP-клиент из fixture ``client``.
    """
    headers = {**VALID_HEADERS, "Idempotency-Key": "ssrf-ok"}
    payload = {**BASE_PAYLOAD, "webhook_url": "https://example.com/webhook"}
    resp = await client.post("/api/v1/payments", json=payload, headers=headers)
    assert resp.status_code == 202


@pytest.mark.parametrize("insecure_key", ["", "change-me", "change-me-super-secret", "   "])
def test_insecure_api_key_rejected(insecure_key: str) -> None:
    """Пустой или дефолтный ключ-заглушка не проходит валидацию настроек.

    Args:
        insecure_key (str): небезопасное значение API_KEY.
    """
    with pytest.raises(ValidationError):
        Settings(api_key=insecure_key)


def test_strong_api_key_accepted() -> None:
    """Нормальный ключ принимается настройками."""
    assert Settings(api_key="s3cret-strong-key").api_key == "s3cret-strong-key"
