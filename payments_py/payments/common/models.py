from enum import Enum
from typing import List, Optional
from pydantic import BaseModel, Field

class TransactionStatus(str, Enum):
    PENDING = "PENDING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    COMPENSATING = "COMPENSATING"
    COMPENSATED = "COMPENSATED"

class AccountCreate(BaseModel):
    user_id: str
    initial_balance_cents: int = Field(default=0, ge=0)

class AccountResponse(BaseModel):
    account_id: str
    user_id: str
    balance_cents: int
    version: int

class BalanceAdjustRequest(BaseModel):
    amount_cents: int
    transaction_id: str

class LedgerEntryCreate(BaseModel):
    entry_id: str
    transaction_id: str
    account_id: str
    debit_cents: int = 0
    credit_cents: int = 0

class LedgerBatchWriteRequest(BaseModel):
    transaction_id: str
    entries: List[LedgerEntryCreate]

class TransactionRequest(BaseModel):
    idempotency_key: str
    from_account_id: str
    to_account_id: str
    amount_cents: int = Field(gt=0)

class TransactionResponse(BaseModel):
    transaction_id: str
    idempotency_key: str
    from_account_id: str
    to_account_id: str
    amount_cents: int
    status: TransactionStatus
    error_message: Optional[str] = None

class FraudCheckRequest(BaseModel):
    transaction_id: str
    from_account_id: str
    amount_cents: int

class FraudCheckResponse(BaseModel):
    transaction_id: str
    is_fraudulent: bool
    reason: Optional[str] = None
