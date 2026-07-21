"""Мелкие утилиты, переиспользуемые в разных слоях приложения."""

from datetime import UTC, datetime

# длина строковых колонок для текста ошибок (см. модели Payment/OutboxEvent)
MAX_ERROR_LENGTH = 1024


def utcnow() -> datetime:
    """Возвращает текущий момент времени в UTC (timezone-aware).

    Returns:
        datetime: текущее время с таймзоной UTC.
    """
    return datetime.now(UTC)


def truncate_error(exc: object, max_length: int = MAX_ERROR_LENGTH) -> str:
    """Приводит исключение к строке, обрезанной под размер колонки БД.

    Args:
        exc (object): исключение (или иной объект) с текстом ошибки.
        max_length (int): максимальная длина результата.

    Returns:
        str: строковое представление ошибки не длиннее ``max_length``.
    """
    return str(exc)[:max_length]
