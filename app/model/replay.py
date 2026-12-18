from datetime import datetime
from uuid import UUID

from sqlalchemy import DateTime, ForeignKey, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.model.base import Base


class DlqReplay(Base):
    """Durable receipt. The source delivery can outlive multiple later retry cycles."""

    __tablename__ = "dlq_replays"

    source_event_id: Mapped[UUID] = mapped_column(primary_key=True)
    payment_id: Mapped[UUID] = mapped_column(ForeignKey("payments.id"))
    source: Mapped[str] = mapped_column(String(6))
    new_event_id: Mapped[UUID] = mapped_column(unique=True)
    previous_state: Mapped[str] = mapped_column(String(9))
    previous_attempt: Mapped[int]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
