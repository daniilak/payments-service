from decimal import Decimal

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str
    rabbitmq_url: str
    api_key: str
    api_host: str
    api_port: int
    api_prefix: str
    currencies: str
    gateway_success_probability: float
    gateway_delay_min_seconds: float
    gateway_delay_max_seconds: float
    webhook_timeout_seconds: float
    outbox_interval_seconds: float
    outbox_batch_limit: int
    retry_limit: int
    retry_ttl_ms: str
    nack_delay_seconds: float
    idempotency_key_max_length: int
    description_max_length: int
    amount_precision: int
    amount_scale: int
    amount_max: Decimal
    payments_exchange: str
    payments_dlx: str
    payments_new_queue: str
    payments_new_routing_key: str
    payments_dlq: str
    payments_dlq_routing_key: str
    retry_queue_prefix: str
    attempt_header: str
    event_type: str

    @field_validator("api_key")
    @classmethod
    def api_key_present(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("API_KEY is empty")
        return value

    @property
    def currency_set(self) -> set[str]:
        return {item.strip() for item in self.currencies.split(",") if item.strip()}

    @property
    def retry_ttls(self) -> list[int]:
        return [int(item) for item in self.retry_ttl_ms.split(",") if item.strip()]


settings = Settings()
