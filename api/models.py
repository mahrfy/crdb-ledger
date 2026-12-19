"""Pydantic request/response models. Bad input is rejected with 422 before SQL."""
from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, Field, StringConstraints, model_validator

MAX_INT8 = 2**63 - 1  # BIGINT upper limit, same as repo.py

# Amounts are integer minor units (piastres/cents), e.g. 10000 = 100.00 EGP.
# strict=True makes "100" and 100.5 validation errors instead of being coerced.
PositiveAmount = Annotated[int, Field(strict=True, gt=0, le=MAX_INT8)]
NonNegativeAmount = Annotated[int, Field(strict=True, ge=0, le=MAX_INT8)]
# Strip names here so a blank name gives 422 instead of hitting the DB CHECK.
AccountName = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)
]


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
    replayed: bool  # True if this key was already used and nothing moved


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
