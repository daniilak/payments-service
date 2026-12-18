from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.model.processing_store import SqlProcessingStore
from app.presenter.integrations.gateway import EmulatedGateway
from app.presenter.integrations.webhook import WebhookClient
from app.presenter.processing import PaymentProcessor


def build_processor(sessions: async_sessionmaker[AsyncSession], settings: Settings) -> PaymentProcessor:
    return PaymentProcessor(
        SqlProcessingStore(sessions),
        EmulatedGateway(
            settings.gateway_success_probability,
            settings.gateway_delay_min_seconds,
            settings.gateway_delay_max_seconds,
        ),
        WebhookClient(settings.webhook_secret, settings.webhook_timeout_seconds),
        lease_seconds=settings.processing_lease_seconds,
        retry_limit=settings.retry_limit,
    )
