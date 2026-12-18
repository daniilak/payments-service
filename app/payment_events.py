from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class PaymentCreated(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    payment_id: UUID
    event_type: Literal["payment.created"]


@dataclass(frozen=True, slots=True)
class OutboxClaim:
    id: UUID
    aggregate_id: UUID
    event_type: str
    payload: object
    lease_token: UUID
    attempts: int
