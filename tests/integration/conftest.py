import os
from collections.abc import AsyncIterator
from uuid import uuid4

import aio_pika
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.config import Settings


def alembic_config(connection: Connection) -> Config:
    cfg = Config("alembic.ini")
    cfg.attributes.update(connection=connection, configure_logger=False)
    return cfg


@pytest.fixture
async def empty_database() -> AsyncIterator[AsyncEngine]:
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("set TEST_DATABASE_URL to run PostgreSQL tests")
    schema = f"test_{uuid4().hex}"
    admin = create_async_engine(url)
    engine = create_async_engine(url, connect_args={"server_settings": {"search_path": schema}})
    try:
        async with admin.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
        try:
            yield engine
        finally:
            await engine.dispose()
            async with admin.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    finally:
        await admin.dispose()


@pytest.fixture
async def sessions(empty_database: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    async with empty_database.connect() as connection:
        await connection.run_sync(lambda conn: command.upgrade(alembic_config(conn), "head"))
    return async_sessionmaker(empty_database, expire_on_commit=False)


@pytest.fixture
async def rabbit_settings(settings: Settings) -> AsyncIterator[Settings]:
    url = os.getenv("TEST_RABBITMQ_URL")
    if not url:
        pytest.skip("set TEST_RABBITMQ_URL to run RabbitMQ tests")
    prefix = f"test.{uuid4().hex}"
    config = settings.model_copy(
        update={
            "rabbitmq_url": url,
            "payments_exchange": prefix,
            "payments_dlx": f"{prefix}.dlx",
            "payments_new_queue": f"{prefix}.new",
            "payments_dlq": f"{prefix}.dlq",
            "retry_queue_prefix": f"{prefix}.retry",
            "retry_ttl_ms": "100,200",
        }
    )
    try:
        yield config
    finally:
        async with await aio_pika.connect(url, timeout=5) as client:
            channel = await client.channel()
            for index in range(1, config.retry_limit):
                await channel.queue_delete(f"{config.retry_queue_prefix}.{index}", if_unused=False, if_empty=False)
            for name in (config.payments_new_queue, config.payments_dlq):
                await channel.queue_delete(name, if_unused=False, if_empty=False)
            for name in (config.payments_exchange, config.payments_dlx):
                await channel.exchange_delete(name, if_unused=False)
