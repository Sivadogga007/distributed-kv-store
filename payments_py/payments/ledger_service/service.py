import asyncio
import uuid
from typing import List, Dict
from fastapi import FastAPI, HTTPException, status
from common.models import LedgerBatchWriteRequest, LedgerEntryCreate

app = FastAPI(title="Ledger Service")

class LedgerRepository:
    def __init__(self):
        self._entries: List[Dict] = []
        self._lock = asyncio.Lock()

    async def write_entries(self, transaction_id: str, entries: List[LedgerEntryCreate]) -> bool:
        async with self._lock:
            total_debits = sum(e.debit_cents for e in entries)
            total_credits = sum(e.credit_cents for e in entries)

            # Double-Entry Invariant Check: Debits MUST equal Credits
            if total_debits != total_credits:
                raise HTTPException(
                    status_code=400,
                    detail=f"Unbalanced Double-Entry Ledger: Debits ({total_debits}) != Credits ({total_credits})"
                )

            for e in entries:
                record = {
                    "entry_id": e.entry_id or f"leg_{uuid.uuid4().hex[:10]}",
                    "transaction_id": transaction_id,
                    "account_id": e.account_id,
                    "debit_cents": e.debit_cents,
                    "credit_cents": e.credit_cents
                }
                self._entries.append(record)
            return True

    async def get_account_ledger_balance(self, account_id: str) -> int:
        async with self._lock:
            balance = 0
            for e in self._entries:
                if e["account_id"] == account_id:
                    balance += (e["credit_cents"] - e["debit_cents"])
            return balance

    def get_all_entries() -> List[Dict]:
        return list(self._entries)

ledger_db = LedgerRepository()

@app.post("/ledger/entries", status_code=status.HTTP_201_CREATED)
async def write_ledger_entries(req: LedgerBatchWriteRequest):
    await ledger_db.write_entries(req.transaction_id, req.entries)
    return {"status": "SUCCESS", "transaction_id": req.transaction_id}

@app.get("/ledger/accounts/{account_id}/balance")
async def get_ledger_balance(account_id: str):
    balance_cents = await ledger_db.get_account_ledger_balance(account_id)
    return {"account_id": account_id, "ledger_derived_balance_cents": balance_cents}
