import asyncio
import uuid
from typing import Dict
from fastapi import FastAPI, HTTPException, status

from common.models import (
    TransactionRequest, TransactionResponse, TransactionStatus,
    BalanceAdjustRequest, LedgerBatchWriteRequest, LedgerEntryCreate,
    FraudCheckRequest
)
from accounts_service.service import accounts_db
from ledger_service.service import ledger_db
from fraud_service.service import fraud_checker
from common.event_bus import event_bus

app = FastAPI(title="Transactions Orchestration Service")

class TransactionsOrchestrator:
    def __init__(self):
        self._transactions: Dict[str, Dict] = {}
        self._idempotency_store: Dict[str, TransactionResponse] = {}
        self._lock = asyncio.Lock()

    async def process_transaction(self, req: TransactionRequest) -> TransactionResponse:
        async with self._lock:
            # 1. Idempotency Check
            if req.idempotency_key in self._idempotency_store:
                return self._idempotency_store[req.idempotency_key]

            transaction_id = f"tx_{uuid.uuid4().hex[:10]}"
            record = {
                "transaction_id": transaction_id,
                "idempotency_key": req.idempotency_key,
                "from_account_id": req.from_account_id,
                "to_account_id": req.to_account_id,
                "amount_cents": req.amount_cents,
                "status": TransactionStatus.PENDING,
                "error_message": None
            }
            self._transactions[transaction_id] = record

        # 2. Fraud Check Evaluation
        fraud_res = fraud_checker.evaluate(FraudCheckRequest(
            transaction_id=transaction_id,
            from_account_id=req.from_account_id,
            amount_cents=req.amount_cents
        ))

        if fraud_res.is_fraudulent:
            record["status"] = TransactionStatus.FAILED
            record["error_message"] = f"Fraud Check Failed: {fraud_res.reason}"
            resp = TransactionResponse(**record)
            self._idempotency_store[req.idempotency_key] = resp
            return resp

        # 3. Account Balance Reserve/Adjustment (Step 1 of Saga)
        try:
            await accounts_db.adjust_balance(req.from_account_id, -req.amount_cents)
        except Exception as e:
            record["status"] = TransactionStatus.FAILED
            record["error_message"] = f"From-account balance adjustment failed: {str(e)}"
            resp = TransactionResponse(**record)
            self._idempotency_store[req.idempotency_key] = resp
            return resp

        # Step 2 of Saga: Credit recipient account
        try:
            await accounts_db.adjust_balance(req.to_account_id, req.amount_cents)
        except Exception as e:
            # SAGA COMPENSATION TRIGGER: Reverse Step 1
            record["status"] = TransactionStatus.COMPENSATING
            await accounts_db.adjust_balance(req.from_account_id, req.amount_cents)
            record["status"] = TransactionStatus.COMPENSATED
            record["error_message"] = f"To-account adjustment failed, compensated from-account: {str(e)}"
            resp = TransactionResponse(**record)
            self._idempotency_store[req.idempotency_key] = resp
            return resp

        # 4. Ledger Double-Entry Write (Step 3 of Saga)
        entries = [
            LedgerEntryCreate(
                entry_id=f"leg_{uuid.uuid4().hex[:8]}",
                transaction_id=transaction_id,
                account_id=req.from_account_id,
                debit_cents=req.amount_cents,
                credit_cents=0
            ),
            LedgerEntryCreate(
                entry_id=f"leg_{uuid.uuid4().hex[:8]}",
                transaction_id=transaction_id,
                account_id=req.to_account_id,
                debit_cents=0,
                credit_cents=req.amount_cents
            )
        ]

        try:
            await ledger_db.write_entries(transaction_id, entries)
        except Exception as e:
            # SAGA COMPENSATION TRIGGER: Reverse Step 1 and Step 2
            record["status"] = TransactionStatus.COMPENSATING
            await accounts_db.adjust_balance(req.from_account_id, req.amount_cents)
            await accounts_db.adjust_balance(req.to_account_id, -req.amount_cents)
            record["status"] = TransactionStatus.COMPENSATED
            record["error_message"] = f"Ledger write failed, compensated both accounts: {str(e)}"
            resp = TransactionResponse(**record)
            self._idempotency_store[req.idempotency_key] = resp
            return resp

        # 5. Finalize Transaction as COMPLETED
        record["status"] = TransactionStatus.COMPLETED
        resp = TransactionResponse(**record)
        self._idempotency_store[req.idempotency_key] = resp

        # Publish transaction event to async bus
        await event_bus.publish("TRANSACTION_COMPLETED", transaction_id, record)
        return resp

orchestrator = TransactionsOrchestrator()

@app.post("/transactions", response_model=TransactionResponse)
async def submit_transaction(req: TransactionRequest):
    return await orchestrator.process_transaction(req)
