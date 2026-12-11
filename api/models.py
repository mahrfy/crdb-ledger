"""Request/response models. Pydantic rejects bad input with 422 before any SQL runs."""
from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, Field, StringConstraints, model_validator

MAX_INT8 = 2**63 - 1  # BIGINT limit, same as repo.py

# Money is an integer number of minor units (piastres): 10000 = 100.00 EGP.
# strict=True rejects "100" (string) and 100.5 (float) instead of silently converting.
PositiveAmount = Annotated[int, Field(strict=True, gt=0, le=MAX_INT8)]
NonNegativeAmount = Annotated[int, Field(strict=True, ge=0, le=MAX_INT8)]
# The DB rejects blank names (CHECK on btrim), so strip spaces here and answer 422, not 500.
AccountName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]


class TransferIn(BaseModel):
    from_account: UUID
    to_account: UUID
    amount_minor: PositiveAmount

    @model_validator(mode="after")
    def accounts_must_differ(self):
        if self.from_account == self.to_account:
            raise ValueError("from_account and to_account must differ")
        return self


class TransferOut(BaseModel):
    transfer_id: UUID
    replayed: bool  # True = this key was already used; nothing moved this time


class TransferDetail(BaseModel):
    id: UUID
    idempotency_key: str
    from_account: UUID
    to_account: UUID
    amount_minor: int
    currency_code: str
    created_at: datetime


class AccountIn(BaseModel):
    account_name: AccountName
    currency_code: str = Field(default="EGP", pattern=r"^[A-Z]{3}$")
    opening_balance_minor: NonNegativeAmount = 0


class AccountOut(BaseModel):
    id: UUID
    account_name: str
    currency_code: str
    balance_minor: int
    created_at: datetime
