import asyncio
from uuid import uuid4

from alembic import command
from sqlalchemy import CheckConstraint, inspect, text
from sqlalchemy.ext.asyncio import AsyncEngine

from app.model.base import Base
from app.model.payment import Payment

from .conftest import alembic_config


async def test_migration_round_trip(empty_database: AsyncEngine):
    async with empty_database.connect() as db:
        await db.run_sync(lambda conn: command.upgrade(alembic_config(conn), "0001_payments_outbox"))
        payment_id = uuid4()
        await db.execute(
            text("""
            INSERT INTO payments (id, amount, currency, idempotency_key, webhook_url)
            VALUES (:id, 42.37, 'RUB', 'existing', 'https://example.com')
        """),
            {"id": payment_id},
        )
        await db.execute(
            text("""
            INSERT INTO outbox (id, aggregate_id, event_type, payload)
            VALUES (:id, :payment_id, 'payment.created', '{}'::jsonb)
        """),
            {"id": uuid4(), "payment_id": payment_id},
        )
        await db.commit()

        await db.run_sync(lambda conn: command.upgrade(alembic_config(conn), "head"))
        assert await db.scalar(text("SELECT aggregate_id FROM outbox WHERE next_attempt_at <= now()")) == payment_id
        checks = await db.run_sync(lambda conn: inspect(conn).get_check_constraints("payments"))
        expected = {c.name for c in Payment.__table__.constraints if isinstance(c, CheckConstraint)}
        assert {check["name"] for check in checks} == expected
        await db.run_sync(lambda conn: command.check(alembic_config(conn)))
        await db.run_sync(lambda conn: command.downgrade(alembic_config(conn), "0001_payments_outbox"))
        assert await db.scalar(text("SELECT id FROM payments")) == payment_id
        await db.run_sync(lambda conn: command.downgrade(alembic_config(conn), "base"))
        tables = await db.run_sync(lambda conn: inspect(conn).get_table_names())
        assert not set(Base.metadata.tables).intersection(tables)


async def test_second_runner_waits_for_migration_lock(empty_database: AsyncEngine):
    async with empty_database.connect() as first, empty_database.connect() as second:
        async with first.begin():
            await first.execute(text("SELECT pg_advisory_xact_lock(728326901214)"))
            task = asyncio.create_task(second.run_sync(lambda conn: command.upgrade(alembic_config(conn), "head")))
            await asyncio.sleep(0.1)
            assert not task.done()
        await asyncio.wait_for(task, timeout=10)
        assert await second.scalar(text("SELECT version_num FROM alembic_version")) == "0004_constraint_names"
