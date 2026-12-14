import logging
from typing import Any

import httpx

from app.config import settings

logger = logging.getLogger(__name__)


class WebhookClient:
    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(settings.webhook_timeout_seconds), follow_redirects=False)

    async def stop(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def deliver(self, url: str, body: dict[str, Any]) -> bool:
        client = self._client
        owns_client = client is None
        if client is None:
            client = httpx.AsyncClient(timeout=httpx.Timeout(settings.webhook_timeout_seconds), follow_redirects=False)
        try:
            response = await client.post(url, json=body)
        except httpx.HTTPError:
            logger.warning("webhook request failed", exc_info=True)
            return False
        finally:
            if owns_client:
                await client.aclose()
        if 200 <= response.status_code < 300:
            return True
        logger.warning("webhook status %s", response.status_code)
        return False
