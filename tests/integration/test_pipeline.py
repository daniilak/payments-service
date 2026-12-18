import asyncio
import hmac
import json
from uuid import UUID

import httpx
from sqlalchemy import select, text

from app.main import create_app
from app.model.outbox import OutboxEvent
from app.model.processing import Processing
from app.worker import create_worker


async def test_end_to_end_retry_and_metrics(sessions, empty_database, rabbit_settings, monkeypatch):
    settings = rabbit_settings.model_copy(
        update={
            "outbox_interval_seconds": 0.05,
            "gateway_success_probability": 1,
        }
    )
    calls = []

    async def receive(request: httpx.Request):
        calls.append(request)
        return httpx.Response(503 if len(calls) < 3 else 204)

    # Only the external merchant is simulated. All service boundaries use real drivers.
    monkeypatch.setattr(httpx, "AsyncHTTPTransport", lambda **kwargs: httpx.MockTransport(receive))
    headers = {"X-API-Key": settings.api_key, "Idempotency-Key": "e2e"}
    api = create_app(settings, engine=empty_database)
    worker = create_worker(settings, engine=empty_database)
    async with (
        httpx.AsyncClient(transport=httpx.ASGITransport(api), base_url="http://api", headers=headers) as client,
        httpx.AsyncClient(transport=httpx.ASGITransport(worker), base_url="http://worker", headers=headers) as probe,
    ):
        assert (await client.get("/ready")).status_code == 200
        assert (await probe.get("/ready")).status_code == 503
        endpoint = "/api/v1/payments"
        data = {"amount": "9999999999999999.99", "currency": "USD", "webhook_url": "https://93.184.216.34/hook"}
        creation = await client.post(endpoint, json=data)
        assert creation.status_code == 202
        payment_id = creation.json()["payment_id"]
        assert "payments_outbox_pending 1.0" in (await client.get("/metrics")).text

        async with worker.router.lifespan_context(worker):
            async with asyncio.timeout(15):
                while True:
                    async with sessions() as session:
                        state = await session.get(Processing, UUID(payment_id))
                        if state and state.webhook_state == "delivered":
                            assert state.webhook_attempt == 3
                            event = (await session.scalars(select(OutboxEvent))).one()
                            assert event.published_at and event.attempts == 1
                            break
                    await asyncio.sleep(0.05)
            assert (await probe.get("/ready")).status_code == 200
            metrics = (await probe.get("/metrics")).text
            assert "payments_collection_up 1.0" in metrics
            assert f'payments_queue_ready{{queue="{settings.payments_dlq}"}} 0.0' in metrics

        details = (await client.get(f"{endpoint}/{payment_id}")).json()
        assert details["status"] == "succeeded" and details["amount"] == data["amount"]
        assert len(calls) == 3
        for request in calls:
            assert request.content == calls[0].content
            assert json.loads(request.content)["processed_at"] == details["processed_at"]
            assert request.headers["Idempotency-Key"] == payment_id
            signed = request.headers["X-Webhook-Timestamp"].encode() + b"." + request.content
            digest = hmac.digest(settings.webhook_secret.encode(), signed, "sha256").hex()
            assert request.headers["X-Webhook-Signature"] == f"sha256={digest}"

        metrics = (await client.get("/metrics")).text
        assert 'payments_webhooks{state="delivered"} 1.0' in metrics
        assert 'route="/api/v1/payments/{payment_id}"' in metrics
        assert payment_id not in metrics
        async with empty_database.begin() as conn:
            await conn.execute(text("UPDATE alembic_version SET version_num='old'"))
        assert (await client.get("/ready")).status_code == 503
