import pytest
import asyncio
from accounts_service.service import accounts_db
from common.models import BalanceAdjustRequest

def test_concurrent_balance_adjustments_no_lost_updates():
    async def _test():
        account = await accounts_db.create_account(user_id="user_test_1", initial_balance_cents=1000)
        acc_id = account.account_id

        # Launch 50 concurrent adjustments (+100 cents each) and 50 adjustments (-50 cents each)
        tasks = []
        for _ in range(50):
            tasks.append(accounts_db.adjust_balance(acc_id, 100))
            tasks.append(accounts_db.adjust_balance(acc_id, -50))

        await asyncio.gather(*tasks)

        # Expected balance: 1000 + (50 * 100) - (50 * 50) = 1000 + 5000 - 2500 = 3500 cents
        final_account = await accounts_db.get_account(acc_id)
        assert final_account.balance_cents == 3500
        assert final_account.version == 101 # Initial version 1 + 100 updates

    asyncio.run(_test())
