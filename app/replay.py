"""Recover one event. Preview leaves the database unchanged and requeues any inspected delivery."""

import argparse
import asyncio
from uuid import UUID

import aio_pika
from aio_pika.abc import AbstractIncomingMessage
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.model.db import create_database
from app.model.replay_store import ReplayRefused, schedule_replay
from app.payment_events import PaymentCreated


def identify(message: AbstractIncomingMessage, settings: Settings) -> tuple[UUID, UUID]:
    try:
        event = PaymentCreated.model_validate_json(message.body, strict=True)
        event_id = UUID(message.correlation_id or "")
    except ValueError as exc:
        raise ReplayRefused("Malformed message or missing original correlation ID") from exc
    deaths = message.headers.get("x-death")
    if not isinstance(deaths, list) or not any(
        isinstance(item, dict) and item.get("queue") == settings.payments_new_queue for item in deaths
    ):
        raise ReplayRefused("Missing death record for the configured payment queue")
    return event.payment_id, event_id


async def replay_head(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    expected: tuple[UUID, UUID] | None = None,
    *,
    apply: bool = False,
) -> tuple[UUID, UUID, UUID | None]:
    if apply and expected is None:
        raise ReplayRefused("An explicit payment and event ID are required")
    async with asyncio.timeout(30), await aio_pika.connect(settings.rabbitmq_url, timeout=5) as connection:
        channel = await connection.channel()
        queue = await channel.get_queue(settings.payments_dlq)
        message = await queue.get(no_ack=False, fail=False, timeout=5)
        if message is None:
            raise ReplayRefused("DLQ is empty")
        try:
            payment_id, event_id = identify(message, settings)
            if expected is not None and expected != (payment_id, event_id):
                raise ReplayRefused("DLQ head differs from the selected event")
            new_id = await schedule_replay(sessions, "dlq", payment_id, event_id, apply=apply)
        except Exception:
            await message.nack(requeue=True)
            raise
        if apply:
            # Commit always precedes ACK. An unacknowledged message can be retried with the same pair.
            await message.ack()
        else:
            await message.nack(requeue=True)
        return payment_id, event_id, new_id


async def run(args: argparse.Namespace) -> None:
    settings = Settings()
    engine, sessions = create_database(settings.database_url)
    try:
        if args.source == "dlq":
            expected = (args.payment_id, args.event_id) if args.payment_id else None
            pid, original, scheduled = await replay_head(sessions, settings, expected, apply=args.apply)
        else:
            pid, original = args.payment_id, args.event_id
            scheduled = await schedule_replay(sessions, "outbox", pid, original, apply=args.apply)
        print(f"payment_id={pid} source_event_id={original} scheduled_event_id={scheduled or 'preview'}")
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", choices=("dlq", "outbox"))
    parser.add_argument("--payment-id", type=UUID)
    parser.add_argument("--event-id", type=UUID)
    parser.add_argument("--apply", action="store_true", help="Commit the selected replay")
    args = parser.parse_args()
    if bool(args.payment_id) != bool(args.event_id) or ((args.apply or args.source == "outbox") and not args.event_id):
        parser.error("specify both --payment-id and --event-id")
    try:
        asyncio.run(run(args))
    except ReplayRefused as exc:
        raise SystemExit(f"Refused: {exc}") from None
    except Exception as exc:
        raise SystemExit(f"Replay failed ({type(exc).__name__}). Check the receipt before retrying.") from None


if __name__ == "__main__":
    main()
