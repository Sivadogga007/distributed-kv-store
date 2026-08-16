import pytest
import asyncio
from accounts_service.service import accounts_db
from transactions_service.service import orchestrator
from common.models import TransactionRequest, TransactionStatus

def test_saga_compensation_on_insufficient_funds():
    async def _test():
        acc1 = await accounts_db.create_account(user_id="user_saga_1", initial_balance_cents=200) # Only $2.00
        acc2 = await accounts_db.create_account(user_id="user_saga_2", initial_balance_cents=1000)

        req = TransactionRequest(
            idempotency_key="idemp_saga_fail_1",
            from_account_id=acc1.account_id,
            to_account_id=acc2.account_id,
            amount_cents=500 # Attempting to transfer $5.00 (Insufficient funds)
        )

        res = await orchestrator.process_transaction(req)
        assert res.status == TransactionStatus.FAILED
        assert "From-account balance adjustment failed" in res.error_message

        # Verify NO partial state change occurred
        final_acc1 = await accounts_db.get_account(acc1.account_id)
        final_acc2 = await accounts_db.get_account(acc2.account_id)

        assert final_acc1.balance_cents == 200
        assert final_acc2.balance_cents == 1000

    asyncio.run(_test())
