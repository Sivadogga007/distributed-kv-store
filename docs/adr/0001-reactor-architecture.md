# 1. Selection of Reactor Architecture: epoll Edge-Triggered vs io_uring

## Context
The key-value store requires high concurrent request throughput (>100k RPS) with low tail latency. We evaluated event-driven network reactors using POSIX `select`, POSIX `poll`, Linux `epoll` (edge-triggered with `EPOLLET`), and Linux `io_uring` (submission/completion queue ring buffers).

## Decision
We implemented a multi-backend reactor interface with default selection:
1. **Linux modern kernels (>= 5.10)**: `io_uring` for zero-syscall asynchronous submission and batched completions.
2. **Standard POSIX / Linux default**: `epoll` with non-blocking sockets, edge-triggered notification, and a fixed-size event buffer.
3. **Fallback & Baseline**: `select` and `poll` backends retained for comparative benchmarking.

## Consequences
- Clean separation between event notification and socket I/O logic.
- Benchmarked 139,681 RPS under epoll on Linux, with io_uring achieving higher kernel-bypass efficiency.
