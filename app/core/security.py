"""Проверка API-ключа. Статический ключ в заголовке - полноценный
OAuth2/JWT для внутреннего сервиса такого размера избыточен.
"""

import secrets

from fastapi import Header, HTTPException, status

from app.core.config import settings


async def require_api_key(x_api_key: str | None = Header(default=None)) -> None:
    """Пускает запрос дальше только с верным X-API-Key.

    Подключается ко всему роутеру платежей как общая зависимость,
    поэтому вызывается перед каждым эндпоинтом автоматически.

    Args:
        x_api_key (str | None): значение заголовка ``X-API-Key``,
            подставляется FastAPI из запроса.

    Raises:
        HTTPException: 401, если заголовок отсутствует или содержит
            неверный ключ.
    """
    if x_api_key is None or not secrets.compare_digest(x_api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key",
        )
