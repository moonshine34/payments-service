"""Эндпоинты платежей. Вся бизнес-логика в payment_service, здесь только
разбор запроса и сборка ответа.
"""

import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_session, require_api_key
from app.schemas import PaymentCreateRequest, PaymentCreateResponse, PaymentDetailResponse
from app.services import payment_service

router = APIRouter(dependencies=[Depends(require_api_key)])


@router.post(
    "",
    response_model=PaymentCreateResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Создать платёж",
)
async def create_payment(
    payload: PaymentCreateRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    session: AsyncSession = Depends(get_session),
) -> PaymentCreateResponse:
    """Ставит платёж в обработку и сразу отвечает 202 со статусом pending.

    Итоговый результат нужно смотреть через ``get_payment``. Повторный
    вызов с тем же ``Idempotency-Key`` вернёт уже созданный платёж вместо
    дубликата.

    Args:
        payload (PaymentCreateRequest): сумма, валюта, описание, метаданные
            и webhook-URL.
        idempotency_key (str): значение заголовка ``Idempotency-Key``.
        session (AsyncSession): сессия БД, внедряется через DI.

    Returns:
        PaymentCreateResponse: краткая информация о принятом платеже.

    Raises:
        HTTPException: 400, если заголовок идемпотентности пуст.
    """
    if not idempotency_key.strip():
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Idempotency-Key header must not be empty",
        )

    payment, _created = await payment_service.create_payment(session, idempotency_key, payload)
    return PaymentCreateResponse.model_validate(payment)


@router.get(
    "/{payment_id}",
    response_model=PaymentDetailResponse,
    summary="Получить информацию о платеже",
)
async def get_payment(
    payment_id: uuid.UUID,
    session: AsyncSession = Depends(get_session),
) -> PaymentDetailResponse:
    """Возвращает подробную информацию о платеже по его идентификатору.

    Args:
        payment_id (uuid.UUID): идентификатор платежа (``payment_id`` из
            ответа на создание).
        session (AsyncSession): сессия БД, внедряется через DI.

    Returns:
        PaymentDetailResponse: полная информация о платеже, включая
        текущий статус.

    Raises:
        HTTPException: 404, если платёж с таким ``payment_id`` не найден.
    """
    payment = await payment_service.get_payment(session, payment_id)
    if payment is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")
    return PaymentDetailResponse.model_validate(payment)
