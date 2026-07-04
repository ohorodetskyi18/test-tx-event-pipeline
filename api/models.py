from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class EventIn(BaseModel):
    """Incoming transaction event payload."""

    id: UUID
    user_id: str = Field(min_length=1)
    amount: Decimal = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    timestamp: datetime

    def to_message(self) -> dict:
        return {
            "id": str(self.id),
            "user_id": self.user_id,
            "amount": str(self.amount),
            "currency": self.currency.upper(),
            "timestamp": self.timestamp.isoformat(),
        }


class SummaryOut(BaseModel):
    user_id: str
    total_usd: Decimal
    transaction_count: int


class TransactionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    user_id: str
    amount_original: Decimal
    currency: str
    amount_usd: Decimal
    fx_rate: Decimal
    fx_rate_is_stale: bool
    timestamp: datetime
    processed_at: datetime


class TransactionsPage(BaseModel):
    page: int
    page_size: int
    total: int
    items: list[TransactionOut]
