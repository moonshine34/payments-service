"""Настройки приложения, читаются из переменных окружения / .env."""

from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# известные значения-заглушки из .env.example / прежних дефолтов - запрещены,
# чтобы сервис не поднялся с публично известным ключом
_INSECURE_API_KEYS = frozenset({"", "change-me", "change-me-super-secret"})


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "payments-service"
    # обязателен, дефолта нет: без явно заданного API_KEY сервис не стартует
    api_key: str

    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    db_echo: bool = False

    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    payments_exchange: str = "payments.exchange"
    payments_retry_exchange: str = "payments.retry.exchange"
    payments_dlx_exchange: str = "payments.dlx.exchange"
    payments_new_queue: str = "payments.new"
    payments_new_routing_key: str = "payments.new"
    payments_dlq_queue: str = "payments.new.dlq"

    # длина = число попыток, значения - секунды задержки перед каждой
    retry_delays_seconds: list[int] = [2, 4, 8]

    outbox_poll_interval_seconds: float = 0.5
    outbox_batch_size: int = 20

    # эмуляция внешнего шлюза - 2-5 сек задержка, 90% успешных платежей
    gateway_min_delay_seconds: float = 2.0
    gateway_max_delay_seconds: float = 5.0
    gateway_success_rate: float = 0.9

    webhook_timeout_seconds: float = 5.0
    webhook_max_attempts: int = 3
    webhook_retry_base_delay_seconds: float = 1.0

    # SSRF-защита: по умолчанию webhook_url не может вести во внутреннюю сеть.
    # Включать только для локальной разработки (например, host.docker.internal).
    webhook_allow_private_networks: bool = False

    @field_validator("api_key")
    @classmethod
    def _reject_insecure_api_key(cls, value: str) -> str:
        """Не даёт запуститься с пустым или общеизвестным ключом-заглушкой.

        Args:
            value (str): значение ``API_KEY`` из окружения.

        Returns:
            str: то же значение, если оно допустимо.

        Raises:
            ValueError: если ключ пустой или совпадает со значением-заглушкой.
        """
        if value.strip() in _INSECURE_API_KEYS:
            raise ValueError(
                "API_KEY must be set to a strong, non-default value "
                "(generate one with `openssl rand -hex 32`)"
            )
        return value


@lru_cache
def get_settings() -> Settings:
    # api_key и прочие поля подставляются pydantic-settings из окружения/.env,
    # а не из вызова конструктора - mypy об этом не знает
    return Settings()  # type: ignore[call-arg]


settings: Settings = get_settings()
