import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import aio_pika
import httpx
import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import DBAPIError

from app.main import create_app
from app.model.db import create_database
from app.model.outbox import OutboxEvent
from app.model.processing import Processing
from app.worker import create_worker


def client(app, settings):
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://service", headers={"X-API-Key": settings.api_key}
    )


async def test_schema_drift_fails_readiness_and_discards_incomplete_scrape(sessions, empty_database, settings):
    api = create_app(settings, engine=empty_database)
    async with client(api, settings) as probe:
        assert (await probe.get("/ready")).status_code == 200
        for relation, column in (("payments", "status"), ("outbox", "payload"), ("processing", "webhook_state")):
            async with empty_database.begin() as db:
                await db.execute(text(f"ALTER TABLE {relation} RENAME COLUMN {column} TO unexpected_name"))
            assert (await probe.get("/ready")).status_code == 503
            assert (await probe.get("/health")).status_code == 200
            if relation == "processing":
                # The outbox query has already succeeded when webhook aggregation fails.
                metrics = (await probe.get("/metrics")).text
                assert "payments_collection_up 0.0" in metrics
                assert "payments_outbox_pending" not in metrics
                assert "payments_webhooks" not in metrics
            async with empty_database.begin() as db:
                await db.execute(text(f"ALTER TABLE {relation} RENAME COLUMN unexpected_name TO {column}"))
            assert (await probe.get("/ready")).status_code == 200


async def test_database_lock_wait_is_bounded_and_pool_recovers(empty_database):
    engine, _ = create_database(empty_database.url.render_as_string(hide_password=False))
    key = uuid4().int % (2**63)
    lock = text("SELECT pg_advisory_xact_lock(:key)")
    try:
        async with empty_database.begin() as holder:
            await holder.execute(lock, {"key": key})
            async with asyncio.timeout(4), engine.connect() as contender:
                assert await contender.scalar(text("SHOW statement_timeout")) == "4s"
                with pytest.raises(DBAPIError) as error:
                    await contender.execute(lock, {"key": key})
                assert error.value.orig.sqlstate == "55P03"
        async with engine.begin() as recovered:
            await recovered.execute(lock, {"key": key})
    finally:
        await engine.dispose()


async def test_read_only_database_cannot_accept_payments(sessions, empty_database, settings):
    api = create_app(settings, engine=empty_database)
    async with client(api, settings) as probe:
        # This isolated engine has one pooled connection. Simulate a read-only standby.
        async with empty_database.begin() as db:
            await db.execute(text("SET default_transaction_read_only = on"))
        assert (await probe.get("/ready")).status_code == 503
        async with empty_database.begin() as db:
            await db.execute(text("SET default_transaction_read_only = off"))
        assert (await probe.get("/ready")).status_code == 200


async def wait_until_ready(probe):
    async with asyncio.timeout(10):
        while (await probe.get("/ready")).status_code != 200:
            await asyncio.sleep(0.05)


async def test_worker_reports_route_loss_until_publication_recovers(
    sessions, empty_database, rabbit_settings, monkeypatch
):
    config = rabbit_settings.model_copy(update={"outbox_interval_seconds": 0.05})
    webhook = AsyncMock()
    monkeypatch.setattr("app.presenter.integrations.webhook.WebhookClient.deliver", webhook)
    worker = create_worker(config, engine=empty_database)
    api = create_app(config, engine=empty_database)
    async with (
        worker.router.lifespan_context(worker),
        client(worker, config) as probe,
        client(api, config) as payments,
        await aio_pika.connect(config.rabbitmq_url, timeout=5) as connection,
    ):
        await wait_until_ready(probe)
        channel = await connection.channel()
        queue = await channel.get_queue(config.payments_new_queue)
        await queue.unbind(config.payments_exchange, routing_key=config.payments_new_routing_key)
        response = await payments.post(
            "/api/v1/payments",
            headers={"Idempotency-Key": "route-loss"},
            json={"amount": "15.00", "currency": "RUB", "webhook_url": "https://merchant.example/hook"},
        )
        assert response.status_code == 202
        async with asyncio.timeout(10):
            while True:
                async with sessions.begin() as session:
                    row = (await session.scalars(select(OutboxEvent))).one()
                    if row.attempts >= 2:
                        assert row.published_at is None and row.last_error
                        # Keep the retry parked while the probes run, even on a slow CI runner.
                        row.next_attempt_at = func.now() + timedelta(minutes=1)
                        break
                await asyncio.sleep(0.05)

        # No rows are due during the next empty cycles, even though the binding is still missing.
        await asyncio.sleep(0.15)
        assert (await probe.get("/ready")).status_code == 503
        assert (await probe.get("/health")).status_code == 200
        assert (await payments.get("/ready")).status_code == 200
        metrics = (await probe.get("/metrics")).text
        assert "payments_collection_up 1.0" in metrics
        assert "payments_worker_ready 0.0" in metrics
        assert "payments_relay_publish_errors_total 2.0" in metrics
        assert "payments_dlq_depth 0.0" in metrics
        webhook.assert_not_awaited()

        # A second replica re-declares the missing binding. Either relay may win the claim.
        peer = create_worker(config, engine=empty_database)
        async with peer.router.lifespan_context(peer), client(peer, config) as peer_probe:
            async with sessions.begin() as session:
                await session.execute(update(OutboxEvent).values(next_attempt_at=func.now()))
            async with asyncio.timeout(10):
                while True:
                    async with sessions() as session:
                        state = await session.get(Processing, row.aggregate_id)
                        current = await session.get(OutboxEvent, row.id)
                        if state and state.webhook_state == "delivered" and current.published_at:
                            assert current.attempts == 3 and current.last_error is None
                            break
                    await asyncio.sleep(0.05)
            await wait_until_ready(probe)
            await wait_until_ready(peer_probe)
            assert "payments_worker_ready 1.0" in (await probe.get("/metrics")).text
            webhook.assert_awaited_once()


async def test_worker_rejects_missing_retry_queue_and_discards_partial_depths(
    sessions, empty_database, rabbit_settings
):
    worker = create_worker(rabbit_settings, engine=empty_database)
    async with (
        worker.router.lifespan_context(worker),
        client(worker, rabbit_settings) as probe,
        await aio_pika.connect(rabbit_settings.rabbitmq_url, timeout=5) as connection,
    ):
        await wait_until_ready(probe)
        channel = await connection.channel()
        await channel.default_exchange.publish(
            aio_pika.Message(body=b"pending"), routing_key=rabbit_settings.payments_dlq
        )
        assert "payments_dlq_depth 1.0" in (await probe.get("/metrics")).text
        await channel.queue_delete(f"{rabbit_settings.retry_queue_prefix}.1")
        assert (await probe.get("/ready")).status_code == 503
        metrics = (await probe.get("/metrics")).text
        assert "payments_worker_ready 0.0" in metrics
        assert "payments_collection_up 0.0" in metrics
        assert "payments_queue_ready" not in metrics and "payments_dlq_depth" not in metrics
        assert (await probe.get("/health")).status_code == 200
