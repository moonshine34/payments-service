"""Переиспользуемые mixin'ы для моделей.

Колонки, которые одинаково повторялись бы в каждой таблице (UUID-первичный
ключ, метка времени создания), вынесены сюда, чтобы объявлять их один раз.
"""

import uuid
from datetime import datetime

from sqlalchemy import DateTime, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column


class UUIDPrimaryKeyMixin:
    """Первичный ключ ``id`` типа UUID со значением по умолчанию ``uuid4``."""

    id: Mapped[uuid.UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid.uuid4)


class CreatedAtMixin:
    """Метка времени создания строки, проставляется на стороне БД."""

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
