import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest

from app.failures import PermanentError
from app.model.outbox import OutboxEvent
from app.payment_events import OutboxClaim, PaymentCreated
from app.presenter.outbox_relay import OutboxRelay


def claim(attempts=0):
    event = OutboxEvent.for_payment_created(uuid4(), datetime.now(UTC))
    return OutboxClaim(event.id, event.aggregate_id, event.event_type, event.payload, uuid4(), attempts)


async def test_bad_event_is_quarantined_and_batch_continues(settings):
    store, publisher = AsyncMock(), AsyncMock()
    broken = replace(claim(), payload=[])
    mismatch = replace(claim(), aggregate_id=uuid4())
    good = claim()
    store.claim.side_effect = [broken, mismatch, good, None]
    await OutboxRelay(store, publisher, settings).publish_pending()
    publisher.publish_created.assert_awaited_once_with(PaymentCreated.model_validate(good.payload), good.id)
    assert store.finish.await_args_list == [
        call(broken, error="InvalidEvent", retry_in=None),
        call(mismatch, error="InvalidEvent", retry_in=None),
        call(good, error=None, retry_in=None),
    ]
    store.prune.assert_awaited_once_with(
        timedelta(seconds=settings.outbox_retention_seconds), settings.outbox_batch_limit
    )


async def test_publish_observer_reports_only_real_attempts(settings):
    store, publisher = AsyncMock(), AsyncMock()
    failed, confirmed = claim(), claim()
    store.claim.side_effect = [replace(claim(), payload=[]), failed, None, None, confirmed, None]
    publisher.publish_created.side_effect = [TimeoutError(), None]
    attempts = []
    relay = OutboxRelay(
        store, publisher, settings, on_publish=lambda event_id, success: attempts.append((event_id, success))
    )
    await relay.publish_pending()
    await relay.publish_pending()
    assert attempts == [(failed.id, False)]
    await relay.publish_pending()
    assert attempts == [(failed.id, False), (confirmed.id, True)]


async def test_backoff_is_bounded_and_exhausted_event_stays_failed(settings, caplog):
    settings = settings.model_copy(update={"outbox_max_attempts": 12, "outbox_batch_limit": 4})
    store, publisher = AsyncMock(), AsyncMock()
    events = [claim(attempts) for attempts in (0, 1, 10, 11)]
    store.claim.side_effect = events
    publisher.publish_created.side_effect = TimeoutError("sensitive detail")
    await OutboxRelay(store, publisher, settings).publish_pending()
    assert store.finish.await_args_list == [
        call(item, error="TimeoutError", retry_in=timedelta(seconds=delay) if delay else None)
        for item, delay in zip(events, (1, 2, 300, None), strict=True)
    ]
    assert "sensitive detail" not in caplog.text


async def test_cancelled_publication_is_left_for_recovery(settings):
    store, publisher = AsyncMock(), AsyncMock()
    store.claim.return_value = claim()
    publisher.publish_created.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await OutboxRelay(store, publisher, settings).publish_pending()
    store.finish.assert_not_awaited()


async def test_permanent_publication_error_does_not_retry(settings):
    store, publisher = AsyncMock(), AsyncMock()
    event = claim()
    store.claim.side_effect = [event, None]
    publisher.publish_created.side_effect = PermanentError()
    await OutboxRelay(store, publisher, settings).publish_pending()
    store.finish.assert_awaited_once_with(event, error="PermanentError", retry_in=None)
