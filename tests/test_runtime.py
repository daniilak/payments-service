import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import ValidationError

from app.config import Settings
from app.main import create_app
from app.worker import create_worker


@pytest.mark.parametrize(
    "invalid",
    [
        {"api_key": " "},
        {"api_key": "same" * 10, "webhook_secret": "same" * 10},
        {"webhook_secret": "too-short"},
        {"metrics_key": "too-short"},
        {"metrics_key": " " * 32},
        {"metrics_key": "a" * 32, "api_key": "a" * 32},
        {"metrics_key": "b" * 32, "webhook_secret": "b" * 32},
        {"gateway_delay_max_seconds": 1, "gateway_delay_min_seconds": 2},
        {"gateway_success_probability": float("nan")},
        {"outbox_interval_seconds": 0},
        {"processing_lease_seconds": 5},
        {"publish_timeout_seconds": 30},
        {"retry_ttl_ms": "1000"},
        {"retry_ttl_ms": "1000,3000"},
        {"retry_ttl_ms": "-1,2"},
        {"payments_new_queue": "payments.dlq"},
        {"payments_dlx": "payments"},
        {"database_url": "sqlite://"},
    ],
)
def test_invalid_runtime_config(settings, invalid):
    with pytest.raises(ValidationError) as error:
        Settings(_env_file=None, **(settings.model_dump() | invalid))
    for secret in (settings.api_key, settings.webhook_secret):
        assert secret not in str(error.value)
        assert secret not in repr(settings)


def test_empty_metrics_key_is_optional(settings, monkeypatch):
    monkeypatch.setenv("METRICS_KEY", "")
    assert Settings(_env_file=None, **settings.model_dump(exclude={"metrics_key"})).metrics_key is None


@pytest.mark.parametrize("factory", [create_app, create_worker])
async def test_metrics_key_has_no_other_access(factory, settings, monkeypatch):
    config = Settings(_env_file=None, **(settings.model_dump() | {"metrics_key": "m" * 32}))
    monkeypatch.setattr("app.monitoring.storage_ready", AsyncMock(return_value=True))
    monkeypatch.setattr("app.monitoring.collect_storage", AsyncMock())
    assert config.metrics_key not in repr(config)
    app = factory(config)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://api") as client:
        client.headers["X-API-Key"] = config.metrics_key
        for path in ("/health", "/ready"):
            assert (await client.get(path)).status_code == 401
        if factory is create_app:
            for path in ("/docs", "/openapi.json", "/api/v1/payments/xyz"):
                assert (await client.get(path)).status_code == 401
        else:
            assert "payments_worker_ready 0.0" in (await client.get("/metrics")).text
        for key in (config.api_key, config.metrics_key):
            assert (await client.get("/metrics", headers={"X-API-Key": key})).status_code == 200
        duplicates = [("X-API-Key", config.api_key), ("X-API-Key", config.metrics_key)]
        assert (await client.get("/metrics", headers=duplicates)).status_code == 401
        assert (await client.get("/metrics", headers={"X-API-Key": config.webhook_secret})).status_code == 401


async def test_stalled_broker_startup_times_out_and_stops(settings, monkeypatch):
    broker = AsyncMock()
    broker.connect.side_effect = asyncio.Event().wait
    monkeypatch.setattr("app.worker.create_broker", lambda _: broker)
    monkeypatch.setattr("app.worker.register_consumer", lambda *_: None)
    monkeypatch.setattr("app.worker.BROKER_STARTUP_TIMEOUT", 0.02)
    app = create_worker(settings)
    async with asyncio.timeout(2):
        with pytest.raises(TimeoutError):
            async with app.router.lifespan_context(app):
                pytest.fail("worker started without RabbitMQ")
    broker.stop.assert_awaited_once()
    broker.start.assert_not_awaited()


async def test_parallel_scrapes_share_only_in_flight_storage_query(settings, monkeypatch):
    entered, release = asyncio.Event(), asyncio.Event()

    async def collect(*_):
        entered.set()
        await release.wait()

    query = AsyncMock(side_effect=collect)
    monkeypatch.setattr("app.monitoring.collect_storage", query)
    app = create_app(settings)
    async with (
        asyncio.timeout(3),
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://api", headers={"X-API-Key": settings.api_key}
        ) as client,
    ):
        scrapes = asyncio.gather(*(client.get("/metrics") for _ in range(5)))
        await entered.wait()
        release.set()
        assert all("payments_collection_up 1.0" in response.text for response in await scrapes)
        query.assert_awaited_once()
        await client.get("/metrics")
        assert query.await_count == 2


async def test_factory_isolates_auth_and_disposes_resources(settings):
    other = settings.model_copy(update={"api_key": "different-key"})
    first = create_app(settings)
    second = create_app(other)
    worker = create_worker(settings)
    async with first.router.lifespan_context(first), second.router.lifespan_context(second):
        for app in (first, second, worker):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://app") as client:
                paths = ["/health", "/ready", "/metrics"]
                if app is not worker:
                    paths.extend(["/docs", "/openapi.json", "/api/v1/payments/xyz"])
                for path in paths:
                    assert (await client.get(path)).status_code == 401
                client.headers["X-API-Key"] = settings.api_key
                assert (await client.get("/health")).status_code == (401 if app is second else 200)
                if app is first:
                    assert "/api/v1/payments" in (await client.get("/openapi.json")).json()["paths"]
                    docs = (await client.get("/docs")).text
                    assert "/api/v1/payments" in docs and settings.api_key not in docs


async def test_failed_readiness_does_not_disable_liveness(settings):
    config = settings.model_copy(update={"database_url": "postgresql+asyncpg://127.0.0.1:1/absent"})
    app = create_app(config)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app), base_url="http://api", headers={"X-API-Key": config.api_key}
        ) as client,
    ):
        result = await client.get("/ready")
        assert result.status_code == 503 and result.json() == {"detail": "not ready"}
        assert (await client.get("/health")).status_code == 200
        assert "payments_collection_up 0.0" in (await client.get("/metrics")).text
