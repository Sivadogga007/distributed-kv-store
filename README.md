# Distributed Key-Value Store & Transaction Engine

[![CI & Quality Gate](https://github.com/Sivadogga007/A-distributed-kv-store/actions/workflows/ci.yml/badge.svg)](https://github.com/Sivadogga007/A-distributed-kv-store/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![C++17](https://img.shields.io/badge/C%2B%2B-17-blue.svg)](https://isocpp.org/)
[![ASan/UBSan](https://img.shields.io/badge/Sanitizers-Clean-brightgreen.svg)]()

A high-performance distributed, fault-tolerant key-value store built in modern C++17 with Raft consensus, an LSM-tree storage engine, an edge-triggered epoll/io_uring asynchronous network reactor, an API gateway, and a distributed payments saga orchestration subsystem.

---

## Key Architectural Components

1. **Network Reactor (`net/`)**:
   - Multi-backend reactor: Linux `epoll` (edge-triggered, non-blocking) and `io_uring` ring buffer completion queues.
   - Work-stealing thread pool and lock-free event queues.
   - HTTP/1.1 streaming parser with zero-copy buffer slicing.

2. **Consensus & Replication (`consensus/`)**:
   - Multi-node Raft consensus with automated leader election, heartbeat timeouts, and log replication.
   - Write-Ahead Log (WAL) with CRC32 checksums and crash-recovery replay.
   - Deterministic fault-injection simulation testing (network partitions, packet loss, clock drift).

3. **Storage Engine (`storage/`)**:
   - Log-Structured Merge-tree (LSM) with in-memory concurrent SkipList memtable.
   - Levelled SSTable compaction with binary search indexing and Murmur3 Bloom filters.
   - Buffer pool with LRU page eviction and crash recovery guarantees.

4. **API Gateway & Routing (`gateway/`)**:
   - RFC 7230 compliant proxying, token-bucket and sliding-window rate limiters.
   - Circuit breakers (Closed $\to$ Open $\to$ Half-Open state machine).
   - HMAC-SHA256 JWT auth verification and Prometheus metrics collector.

5. **Payments Subsystem (`payments_py/`)**:
   - Double-entry ledger with balance invariants.
   - Distributed transactions using the Saga pattern with compensating actions.
   - Idempotency key tracking and real-time fraud checks.

---

## Build & Run

```bash
# Build C++ binaries
mkdir -p build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTS=ON -DBUILD_BENCHMARKS=ON
cmake --build . --parallel $(nproc)

# Run test suite
ctest --output-on-failure

# Launch 3-node cluster with Prometheus & Grafana
docker compose up --build
```
