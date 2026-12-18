import random
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

from app.domain.payment import PaymentStatus


@dataclass(frozen=True, slots=True)
class EmulatedGateway:
    success_probability: float
    min_seconds: float
    max_seconds: float

    def plan(self, idempotency_key: UUID) -> tuple[PaymentStatus, timedelta]:
        # Repeating the same request even before the first commit gives the same decision.
        rng = random.Random(idempotency_key.int)
        success = rng.random() < self.success_probability
        status = PaymentStatus.SUCCEEDED if success else PaymentStatus.FAILED
        return status, timedelta(seconds=rng.uniform(self.min_seconds, self.max_seconds))
