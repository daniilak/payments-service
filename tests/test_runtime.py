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
        Settings.model_validate(settings.model_dump() | invalid)
    for secret in (settings.api_key, settings.webhook_secret):
        assert secret not in str(error.value)
        assert secret not in repr(settings)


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
