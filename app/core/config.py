"""Настройки приложения, читаются из переменных окружения / .env."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "payments-service"
    api_key: str = "change-me"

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


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings: Settings = get_settings()
