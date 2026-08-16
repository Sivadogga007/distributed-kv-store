import asyncio
import uuid
from typing import Dict
from fastapi import FastAPI, HTTPException, status
from common.models import AccountCreate, AccountResponse, BalanceAdjustRequest
from common.tracing import get_correlation_id

app = FastAPI(title="Accounts Service")

class AccountsRepository:
    def __init__(self):
        self._accounts: Dict[str, Dict] = {}
        self._locks: Dict[str, asyncio.Lock] = {}
        self._global_lock = asyncio.Lock()

    async def get_account_lock(self, account_id: str) -> asyncio.Lock:
        async with self._global_lock:
            if account_id not in self._locks:
                self._locks[account_id] = asyncio.Lock()
            return self._locks[account_id]

    async def create_account(self, user_id: str, initial_balance_cents: int) -> AccountResponse:
        account_id = f"acc_{uuid.uuid4().hex[:10]}"
        lock = await self.get_account_lock(account_id)
        async with lock:
            account_data = {
                "account_id": account_id,
                "user_id": user_id,
                "balance_cents": initial_balance_cents,
                "version": 1
            }
            self._accounts[account_id] = account_data
            return AccountResponse(**account_data)

    async def get_account(self, account_id: str) -> AccountResponse:
        if account_id not in self._accounts:
            raise HTTPException(status_code=404, detail=f"Account {account_id} not found")
        return AccountResponse(**self._accounts[account_id])

    async def adjust_balance(self, account_id: str, amount_cents: int) -> AccountResponse:
        lock = await self.get_account_lock(account_id)
        async with lock:
            if account_id not in self._accounts:
                raise HTTPException(status_code=404, detail=f"Account {account_id} not found")
            
            current = self._accounts[account_id]
            new_balance = current["balance_cents"] + amount_cents
            if new_balance < 0:
                raise HTTPException(status_code=400, detail="Insufficient funds for account adjustment")

            current["balance_cents"] = new_balance
            current["version"] += 1
            return AccountResponse(**current)

    def get_all_accounts(self) -> Dict[str, Dict]:
        return dict(self._accounts)

accounts_db = AccountsRepository()

@app.post("/accounts", response_model=AccountResponse, status_code=status.HTTP_201_CREATED)
async def create_account(req: AccountCreate):
    return await accounts_db.create_account(req.user_id, req.initial_balance_cents)

@app.get("/accounts/{account_id}", response_model=AccountResponse)
async def get_account(account_id: str):
    return await accounts_db.get_account(account_id)

@app.post("/accounts/{account_id}/adjust", response_model=AccountResponse)
async def adjust_balance(account_id: str, req: BalanceAdjustRequest):
    return await accounts_db.adjust_balance(account_id, req.amount_cents)
