import pytest
from fraud_service.service import fraud_checker
from common.models import FraudCheckRequest

def test_fraud_blocklist():
    req = FraudCheckRequest(transaction_id="tx_f1", from_account_id="acc_blocked_001", amount_cents=100)
    res = fraud_checker.evaluate(req)
    assert res.is_fraudulent is True
    assert "global fraud blocklist" in res.reason

def test_fraud_large_amount_threshold():
    req = FraudCheckRequest(transaction_id="tx_f2", from_account_id="acc_normal", amount_cents=5_000_000) # $50,000 transfer
    res = fraud_checker.evaluate(req)
    assert res.is_fraudulent is True
    assert "exceeds fraud threshold" in res.reason

def test_fraud_velocity_limit():
    acc_id = "acc_velocity_test"
    for i in range(5):
        req = FraudCheckRequest(transaction_id=f"tx_v_{i}", from_account_id=acc_id, amount_cents=100)
        res = fraud_checker.evaluate(req)
        assert res.is_fraudulent is False

    # 6th rapid request should trigger velocity fraud rule
    req_6 = FraudCheckRequest(transaction_id="tx_v_6", from_account_id=acc_id, amount_cents=100)
    res_6 = fraud_checker.evaluate(req_6)
    assert res_6.is_fraudulent is True
    assert "Velocity limit exceeded" in res_6.reason
