import pytest
import asyncio
from accounts_service.service import accounts_db
from transactions_service.service import orchestrator
from common.models import TransactionRequest, TransactionStatus

def test_idempotent_transaction_resubmission():
    async def _test():
        acc1 = await accounts_db.create_account(user_id="user_idemp_1", initial_balance_cents=2000)
        acc2 = await accounts_db.create_account(user_id="user_idemp_2", initial_balance_cents=500)

        req = TransactionRequest(
            idempotency_key="idemp_key_unique_99",
            from_account_id=acc1.account_id,
            to_account_id=acc2.account_id,
            amount_cents=500
        )

        # First submission
        res1 = await orchestrator.process_transaction(req)
        assert res1.status == TransactionStatus.COMPLETED

        # Duplicate submission with exact same idempotency key
        res2 = await orchestrator.process_transaction(req)
        assert res2.status == TransactionStatus.COMPLETED
        assert res2.transaction_id == res1.transaction_id

        # Verify balance was adjusted ONLY ONCE
        final_acc1 = await accounts_db.get_account(acc1.account_id)
        final_acc2 = await accounts_db.get_account(acc2.account_id)

        assert final_acc1.balance_cents == 1500 # 2000 - 500
        assert final_acc2.balance_cents == 1000 # 500 + 500

    asyncio.run(_test())
