import asyncio
import time
from typing import Dict, List
from fastapi import FastAPI
from common.models import FraudCheckRequest, FraudCheckResponse

app = FastAPI(title="Fraud Check Service")

class FraudChecker:
    def __init__(self):
        self.blocklist = {"acc_blocked_001", "acc_hacker_999"}
        self.amount_threshold_cents = 1_000_000 # $10,000 threshold
        self.velocity_window_sec = 60
        self.velocity_limit = 5
        self._history: Dict[str, List[float]] = {}

    def evaluate(self, req: FraudCheckRequest) -> FraudCheckResponse:
        # 1. Blocklist Check
        if req.from_account_id in self.blocklist:
            return FraudCheckResponse(
                transaction_id=req.transaction_id,
                is_fraudulent=True,
                reason=f"Account {req.from_account_id} is in global fraud blocklist"
            )

        # 2. Large Amount Threshold Check
        if req.amount_cents > self.amount_threshold_cents:
            return FraudCheckResponse(
                transaction_id=req.transaction_id,
                is_fraudulent=True,
                reason=f"Amount {req.amount_cents} cents exceeds fraud threshold {self.amount_threshold_cents}"
            )

        # 3. Velocity Limit Check
        now = time.time()
        timestamps = self._history.get(req.from_account_id, [])
        recent_timestamps = [t for t in timestamps if now - t <= self.velocity_window_sec]
        recent_timestamps.append(now)
        self._history[req.from_account_id] = recent_timestamps

        if len(recent_timestamps) > self.velocity_limit:
            return FraudCheckResponse(
                transaction_id=req.transaction_id,
                is_fraudulent=True,
                reason=f"Velocity limit exceeded: {len(recent_timestamps)} transfers in {self.velocity_window_sec}s"
            )

        return FraudCheckResponse(
            transaction_id=req.transaction_id,
            is_fraudulent=False,
            reason=None
        )

fraud_checker = FraudChecker()

@app.post("/fraud/check", response_model=FraudCheckResponse)
async def check_fraud(req: FraudCheckRequest):
    return fraud_checker.evaluate(req)
