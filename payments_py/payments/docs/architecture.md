# Architecture Specification: Payments/Fintech Microservices Platform (Python, FastAPI)

## 1. System Overview

The **Payments/Fintech Microservices Platform** is a multi-service financial architecture engineered in **Python 3.11+** (FastAPI, Pydantic, asyncio) focusing on transaction correctness, idempotency, double-entry ledger consistency, and saga-style compensation.

```
Client Request (with Idempotency Key)
                  |
                  v
+-----------------------------------------------------------------------+
|                    Transactions Orchestrator Service                  |
|                                                                       |
|  1. Check Idempotency Store (Return cached response if duplicate)     |
|  2. Trigger Fraud Check Evaluation                                    |
|  3. Execute Account Reserve/Credit (Row-Level Locking)                |
|  4. Commit Append-Only Double-Entry Ledger Writes                     |
|  5. Handle Saga Compensation (Reverse earlier steps if any step fails)|
+-----------------------------------------------------------------------+
      |                   |                     |
      v                   v                     v
+------------+    +---------------+    +-------------------+
|  Accounts  |    | Double-Entry  |    |  Rule-Based Fraud |
|  Service   |    | Ledger        |    |  Check Service    |
| (Balances) |    | (Zero-Sum)    |    |  (Velocity/Limit) |
+------------+    +---------------+    +-------------------+
```

---

## 2. Service Boundaries & Strict Data Ownership

1. **`accounts` Service**: Owns user balances and versioned row-level locks (`SELECT FOR UPDATE`). Stores all values in integer cents (never floating point).
2. **`transactions` Service**: Orchestrates money transfers and handles client idempotency keys. State machine: `PENDING` -> `COMPLETED` / `FAILED` -> `COMPENSATING` -> `COMPENSATED`.
3. **`ledger` Service**: Owns the append-only, immutable double-entry ledger structure (`debit_cents`, `credit_cents`). Strictly enforces debits == credits zero-sum invariant.
4. **`fraud_service`**: Rule evaluation engine checking velocity limits (max 5 transfers/min), high amount threshold ($10,000 limit), and blocklists.

---

## 3. Resilience & Saga Compensating Transactions

```
                        +----------------------+
                        |  Initiate Transfer   |
                        +----------------------+
                                   |
                         [Fraud Check Passed]
                                   v
                        +----------------------+
                        |  Debit From-Account  |
                        +----------------------+
                         /                    \
                   [Success]               [Failure]
                     /                        \
        +--------------------+          +----------------+
        | Credit To-Account  |          | Status: FAILED |
        +--------------------+          +----------------+
          /                \
     [Success]          [Failure]
        /                  \
+---------------+   +-----------------------------+
| Ledger Write  |   | Saga Compensation:          |
+---------------+   | Rebalance Debit Account     |
  /           \     | Status: COMPENSATED         |
[Success]   [Fail]  +-----------------------------+
   |           |
+------+  +------------------------------------+
| OK   |  | Saga Compensation:                 |
+------+  | Rebalance Both From & To Accounts  |
          | Status: COMPENSATED                |
          +------------------------------------+
```
