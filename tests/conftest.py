from secrets import token_hex

import pytest

from app.config import Settings


@pytest.fixture
def settings() -> Settings:
    return Settings(
        _env_file=None,
        api_key=token_hex(24),
        webhook_secret=token_hex(32),
        database_url="postgresql+asyncpg://db.invalid/payments",
        rabbitmq_url="amqp://rabbit.invalid/",
        gateway_delay_min_seconds=0,
        gateway_delay_max_seconds=0,
    )
