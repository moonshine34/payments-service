from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Общий предок всех моделей. Нужен, чтобы у всех была одна metadata,
    на неё смотрит Alembic при генерации миграций."""
