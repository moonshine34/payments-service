"""Схемы запросов и ответов для эндпоинтов платежей."""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, HttpUrl, field_serializer, field_validator

from app.core.ssrf import check_url_static
from app.models import Currency, PaymentStatus


class PaymentCreateRequest(BaseModel):
    """Тело POST /api/v1/payments.

    Idempotency-Key в схему не входит, это заголовок запроса, а не часть тела.
    """

    amount: Decimal = Field(gt=0)
    currency: Currency
    description: str | None = Field(default=None, max_length=1024)
    metadata: dict[str, Any] | None = None
    webhook_url: HttpUrl

    @field_validator("webhook_url")
    @classmethod
    def _no_ssrf(cls, value: HttpUrl) -> HttpUrl:
        """Отклоняет webhook_url, ведущий на заведомо внутренний адрес.

        Args:
            value (HttpUrl): разобранный pydantic'ом URL.

        Returns:
            HttpUrl: тот же URL, если он допустим.

        Raises:
            WebhookURLNotAllowedError: (подкласс ValueError, отдаётся
                клиенту как 422) если адрес недопустим.
        """
        check_url_static(str(value))
        return value


class PaymentCreateResponse(BaseModel):
    """Ответ 202 Accepted. Платёж ещё не обработан, поэтому здесь только
    то, что известно на момент приёма запроса - остальное через GET."""

    model_config = ConfigDict(from_attributes=True)

    payment_id: uuid.UUID = Field(validation_alias="id")
    status: PaymentStatus
    created_at: datetime


class PaymentDetailResponse(BaseModel):
    """Ответ GET /api/v1/payments/{payment_id}."""

    model_config = ConfigDict(from_attributes=True)

    payment_id: uuid.UUID = Field(validation_alias="id")
    amount: Decimal
    currency: Currency
    description: str | None
    metadata: dict[str, Any] | None = Field(validation_alias="payment_metadata")
    status: PaymentStatus
    error_message: str | None
    webhook_url: str
    idempotency_key: str
    created_at: datetime
    processed_at: datetime | None

    @field_serializer("amount")
    def serialize_amount(self, amount: Decimal) -> str:
        """Сериализует сумму строкой, а не числом с плавающей точкой.

        Args:
            amount (Decimal): сумма платежа как хранится в модели.

        Returns:
            str: сумма в виде строки, чтобы клиент не потерял точность
            при разборе JSON в float.
        """
        return str(amount)


class ErrorResponse(BaseModel):
    detail: str
