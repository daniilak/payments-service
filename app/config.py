from itertools import pairwise
from typing import Annotated, Literal, Self

from pydantic import Field, PositiveFloat, PositiveInt, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

Port = Annotated[int, Field(ge=1, le=65535)]
Name = Annotated[str, Field(min_length=1, max_length=240)]


class DatabaseSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
        allow_inf_nan=False,
        hide_input_in_errors=True,
    )

    database_url: str = Field(pattern=r"^postgresql\+asyncpg://.+", repr=False)


class Settings(DatabaseSettings):
    rabbitmq_url: str = Field(pattern=r"^amqps?://.+", repr=False)
    api_key: str = Field(repr=False)
    webhook_secret: str = Field(min_length=32, repr=False)
    metrics_key: str | None = Field(default=None, min_length=32, repr=False)
    api_host: str = "127.0.0.1"
    api_port: Port = 8000
    worker_port: Port = 8001
    api_prefix: str = Field(default="/api/v1", pattern=r"^(/[a-zA-Z0-9_-]+)+$")

    gateway_success_probability: float = Field(default=0.9, ge=0, le=1)
    gateway_delay_min_seconds: float = Field(default=2, ge=0)
    gateway_delay_max_seconds: float = Field(default=5, ge=0)
    webhook_timeout_seconds: PositiveFloat = 5
    processing_lease_seconds: PositiveInt = 30

    outbox_interval_seconds: PositiveFloat = 1
    outbox_batch_limit: PositiveInt = 50
    outbox_lease_seconds: PositiveInt = 30
    outbox_max_attempts: PositiveInt = 10
    outbox_retention_seconds: PositiveInt = 604800
    publish_timeout_seconds: PositiveFloat = 5

    retry_limit: int = Field(default=3, ge=1, le=10)
    retry_ttl_ms: str = "1000,2000"
    nack_delay_seconds: PositiveFloat = 1
    payments_exchange: Name = "payments"
    payments_dlx: Name = "payments.dlx"
    payments_new_queue: Name = "payments.new"
    payments_new_routing_key: Name = "payments.new"
    payments_dlq: Name = "payments.dlq"
    payments_dlq_routing_key: Name = "payments.dlq"
    retry_queue_prefix: Name = "payments.retry"
    attempt_header: Name = "x-attempt"
    event_type: Literal["payment.created"] = "payment.created"

    @field_validator("metrics_key", mode="before")
    @classmethod
    def optional_metrics_key(cls, value: object) -> object:
        return None if value == "" else value

    @field_validator("api_key", "webhook_secret", "metrics_key")
    @classmethod
    def validate_secret(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value or any(not 33 <= ord(char) <= 126 for char in value):
            raise ValueError("expected a non-empty ASCII secret without whitespace")
        return value

    @property
    def retry_ttls(self) -> list[int]:
        return [int(item) for item in self.retry_ttl_ms.split(",")] if self.retry_ttl_ms else []

    @model_validator(mode="after")
    def validate_runtime(self) -> Self:
        if self.api_key == self.webhook_secret or self.metrics_key in (self.api_key, self.webhook_secret):
            raise ValueError("use independent API, webhook and metrics secrets")
        if self.gateway_delay_min_seconds > self.gateway_delay_max_seconds:
            raise ValueError("invalid gateway delay range")
        if self.processing_lease_seconds <= max(self.gateway_delay_max_seconds, self.webhook_timeout_seconds):
            raise ValueError("processing lease must outlast each external operation")
        if self.outbox_lease_seconds <= self.publish_timeout_seconds:
            raise ValueError("outbox lease must exceed publish timeout")
        ttls = self.retry_ttls
        if len(ttls) != self.retry_limit - 1 or any(not 0 < ttl <= 2**31 - 1 for ttl in ttls):
            raise ValueError("set one positive TTL per retry")
        if any(right != left * 2 for left, right in pairwise(ttls)):
            raise ValueError("retry delays must double")
        queues = [self.payments_new_queue, self.payments_dlq]
        queues.extend(f"{self.retry_queue_prefix}.{index}" for index in range(1, self.retry_limit))
        if len(queues) != len(set(queues)) or self.payments_exchange == self.payments_dlx:
            raise ValueError("queues and exchanges must have distinct names")
        return self
