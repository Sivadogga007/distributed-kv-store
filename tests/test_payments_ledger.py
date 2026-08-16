import pytest
import asyncio
from fastapi import HTTPException
from ledger_service.service import ledger_db
from common.models import LedgerEntryCreate

def test_unbalanced_ledger_rejection():
    async def _test():
        unbalanced_entries = [
            LedgerEntryCreate(entry_id="e1", transaction_id="tx_1", account_id="acc_a", debit_cents=500, credit_cents=0),
            LedgerEntryCreate(entry_id="e2", transaction_id="tx_1", account_id="acc_b", debit_cents=0, credit_cents=400) # Unbalanced! 500 != 400
        ]

        with pytest.raises(HTTPException) as exc_info:
            await ledger_db.write_entries("tx_1", unbalanced_entries)

        assert exc_info.value.status_code == 400
        assert "Unbalanced Double-Entry Ledger" in exc_info.value.detail

    asyncio.run(_test())

def test_balanced_ledger_write_and_balance_reconstruction():
    async def _test():
        balanced_entries = [
            LedgerEntryCreate(entry_id="e3", transaction_id="tx_2", account_id="acc_x", debit_cents=1000, credit_cents=0),
            LedgerEntryCreate(entry_id="e4", transaction_id="tx_2", account_id="acc_y", debit_cents=0, credit_cents=1000)
        ]

        result = await ledger_db.write_entries("tx_2", balanced_entries)
        assert result is True

        balance_x = await ledger_db.get_account_ledger_balance("acc_x")
        balance_y = await ledger_db.get_account_ledger_balance("acc_y")

        assert balance_x == -1000 # Debited 1000
        assert balance_y == 1000  # Credited 1000

    asyncio.run(_test())
