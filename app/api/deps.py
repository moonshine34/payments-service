"""Общие зависимости эндпоинтов, чтобы не тянуть их из app.db /
app.core.security напрямую в каждом файле.
"""

from app.core.security import require_api_key
from app.db import get_session

__all__ = ["get_session", "require_api_key"]
