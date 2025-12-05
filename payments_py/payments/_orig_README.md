# Payments / Fintech Microservices Platform (Python, FastAPI)

A distributed, multi-service payment platform built in **Python 3.11+** (FastAPI, Pydantic, asyncio) demonstrating **strict data boundaries**, **row-level concurrency locking**, **idempotency**, **immutable double-entry ledger verification**, and **Saga compensating transactions**.

---

## Directory Structure

```
04-payments-microservices/
├── README.md                   # Setup & execution guide
├── requirements.txt            # Python dependencies
├── common/                     # Shared models & tracing
│   ├── models.py               # Pydantic schemas (integer cents balance, transactions, ledger)
│   ├── tracing.py              # Correlation ID tracking context
│   └── event_bus.py            # Async event broker with Dead-Letter Queue (DLQ)
├── accounts_service/           # Accounts Microservice
│   └── service.py              # Balance management & row-level mutex locking
├── ledger_service/             # Ledger Microservice
│   └── service.py              # Immutable double-entry ledger & zero-sum verification
├── fraud_service/              # Fraud Microservice
│   └── service.py              # Velocity, amount threshold, and blocklist rule engine
├── transactions_service/       # Transactions Orchestrator
│   └── service.py              # Idempotency key handling & Saga compensating workflow
├── tests/                      # Automated pytest suite
│   ├── test_accounts.py        # Concurrent balance adjustment lost-update tests
│   ├── test_ledger.py          # Double-entry debits=credits invariant tests
│   ├── test_idempotency.py     # Idempotency key re-submission tests
│   ├── test_saga_compensation.py # Saga rollback compensation tests
│   └── test_fraud_detection.py # Fraud rule evaluation tests
├── benchmarks/                 # Concurrency benchmark & reconciliation suite
│   └── benchmark_payments.py   # High-concurrency transfer benchmark & reconciliation engine
└── docs/                       # Technical documentation
    ├── architecture.md         # Architecture design specification
    └── benchmark_report.md     # Performance report & metrics defense matrix
```

---

## Running Test Suite

```bash
# Run pytest async test suite
pytest tests/ -v
```

---

## Running Benchmarks & Reconciliation Engine

```bash
# Run benchmark and automated zero-discrepancy reconciliation engine
python3 benchmarks/benchmark_payments.py
```
