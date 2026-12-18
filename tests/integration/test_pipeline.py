import asyncio
import hmac
import json
import ssl
from functools import partial
from uuid import UUID

import httpx
import pytest
import trustme
from sqlalchemy import select, text

from app.main import create_app
from app.model.outbox import OutboxEvent
from app.model.processing import Processing
from app.worker import create_worker


@pytest.fixture
async def merchant(monkeypatch):
    # The test CA is trusted only by this client. The certificate covers the name, not the pinned IP.
    authority = trustme.CA()
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    authority.issue_cert("merchant.example").configure_cert(server_context)
    client_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    authority.configure_trust(client_context)
    calls = []

    async def receive(reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            lines = head.split(b"\r\n")
            headers = httpx.Headers([line.split(b": ", 1) for line in lines[1:] if line])
            body = await reader.readexactly(int(headers["Content-Length"]))
            calls.append((lines[0], headers, body))
            status = b"503 Unavailable" if len(calls) < 3 else b"204 No Content"
            writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    async with await asyncio.start_server(receive, "127.0.0.1", 0, ssl=server_context) as server:
        port = server.sockets[0].getsockname()[1]

        async def local_address(host, target_port):
            assert host == "merchant.example" and target_port == port
            return ["127.0.0.1"]

        monkeypatch.setattr("app.presenter.integrations.webhook._resolve", local_address)
        monkeypatch.setattr(httpx, "AsyncHTTPTransport", partial(httpx.AsyncHTTPTransport, verify=client_context))
        yield f"merchant.example:{port}", calls


async def test_end_to_end_retry_and_metrics(sessions, empty_database, rabbit_settings, merchant):
    settings = rabbit_settings.model_copy(
        update={
            "outbox_interval_seconds": 0.05,
            "gateway_success_probability": 1,
        }
    )
    address, calls = merchant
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
        data = {"amount": "9999999999999999.99", "currency": "USD", "webhook_url": f"https://{address}/hook"}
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
        for request_line, received_headers, body in calls:
            assert request_line == b"POST /hook HTTP/1.1"
            assert received_headers["Host"] == address
            assert body == calls[0][2]
            assert json.loads(body)["processed_at"] == details["processed_at"]
            assert received_headers["Idempotency-Key"] == payment_id
            signed = received_headers["X-Webhook-Timestamp"].encode() + b"." + body
            digest = hmac.digest(settings.webhook_secret.encode(), signed, "sha256").hex()
            assert received_headers["X-Webhook-Signature"] == f"sha256={digest}"

        metrics = (await client.get("/metrics")).text
        assert 'payments_webhooks{state="delivered"} 1.0' in metrics
        assert 'route="/api/v1/payments/{payment_id}"' in metrics
        assert payment_id not in metrics
        async with empty_database.begin() as conn:
            await conn.execute(text("UPDATE alembic_version SET version_num='old'"))
        assert (await client.get("/ready")).status_code == 503
