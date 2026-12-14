import logging
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.model.repositories import OutboxRepository
from app.presenter.integrations.broker import RabbitPublisher

logger = logging.getLogger(__name__)


class OutboxRelay:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], publisher: RabbitPublisher) -> None:
        self._session_factory = session_factory
        self._publisher = publisher

    async def publish_pending(self) -> None:
        for _ in range(settings.outbox_batch_limit):
            try:
                published = await self._publish_one()
            except Exception:
                logger.exception("outbox publish failed")
                return
            if not published:
                return

    async def _publish_one(self) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                event = await OutboxRepository(session).lock_next_unpublished()
                if event is None:
                    return False
                payload: dict[str, Any] = dict(event.payload)
                event_id = event.id
                await self._publisher.publish_created(payload)
                event.mark_published()
            logger.info("outbox %s published", event_id)
            return True
