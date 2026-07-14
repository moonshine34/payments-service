"""Модель платежа и связанные перечисления."""

import uuid
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING

from sqlalchemy import JSON, DateTime, Enum, Numeric, String, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.outbox import OutboxEvent


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    """pending -> succeeded/failed, обратных переходов нет.

    Consumer использует статус как флаг "уже обработано" при повторной
    доставке сообщения из очереди.
    """

    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Payment(Base):
    __tablename__ = "payments"

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)
    idempotency_key: Mapped[str] = mapped_column(
        String(255), unique=True, index=True, nullable=False
    )
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2), nullable=False)
    currency: Mapped[Currency] = mapped_column(
        Enum(Currency, name="currency_enum", native_enum=False, length=3),
        nullable=False,
    )
    description: Mapped[str | None] = mapped_column(String(1024), nullable=True)

    # metadata занято DeclarativeBase, поэтому атрибут переименован, колонка в БД всё равно metadata
    payment_metadata: Mapped[dict | None] = mapped_column("metadata", JSON, nullable=True)

    status: Mapped[PaymentStatus] = mapped_column(
        Enum(PaymentStatus, name="payment_status_enum", native_enum=False, length=16),
        nullable=False,
        default=PaymentStatus.PENDING,
        server_default=PaymentStatus.PENDING.value,
    )
    error_message: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    webhook_url: Mapped[str] = mapped_column(String(2048), nullable=False)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    # проставляется после успешной отправки webhook, чтобы retry не слал его повторно
    notified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    outbox_events: Mapped[list["OutboxEvent"]] = relationship(
        back_populates="payment", cascade="all, delete-orphan"
    )
