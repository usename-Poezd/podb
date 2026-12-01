# podb Wiki

> Thread-per-core in-memory KV engine in C++20 with MVCC, 2PC transactions, WAL durability and crash recovery.

## What Is podb

`podb` is a key-value engine where each CPU core owns its data partition. External clients communicate over gRPC, while requests within the process are routed by `hash(key) % num_cores` through lock-free queues.

**Key features:**
- Non-transactional `Get` / `Set` with hash-based routing;
- MVCC with Snapshot Isolation for transactional operations;
- Two-Phase Commit (2PC) for multi-key transactions;
- Per-core WAL for durability;
- Snapshot checkpointing for fast recovery;
- Crash recovery with support for repartitioning when the core count changes;
- MVCC garbage collection with a watermark.

## Quick Start

```bash
make build
./build/db_engine --cores 4 --port 9906 --data-dir ./data
```

More details: [Build-Deploy](Build-Deploy)

## Navigation

### Architecture
- [Architecture-Overview](Architecture-Overview) — system overview, layers, principles
- [Request-Flow](Request-Flow) — non-transactional request flow
- [Transaction-Flow](Transaction-Flow) — transaction flow through 2PC

### Modules: Core
- [Core-Task](Core-Task) — internal message envelope (22 types)
- [Core-Worker](Core-Worker) — core runtime (event loop, transport, CPU affinity)
- [Core-CoreDispatcher](Core-CoreDispatcher) — central dispatcher on Core 0
- [Core-SlabAllocator](Core-SlabAllocator) — generation-based slot allocator
- [Core-Clock](Core-Clock) — time abstraction
- [Core-Types](Core-Types) — BinaryValue

### Modules: Data and Execution
- [Storage-StorageEngine](Storage-StorageEngine) — MVCC store
- [Execution-KvExecutor](Execution-KvExecutor) — operation executor
- [Router](Router) — key-based routing

### Modules: Protocol and Async
- [Handlers-GrpcHandler](Handlers-GrpcHandler) — gRPC handlers
- [Async-RequestTracker](Async-RequestTracker) — request correlation

### Modules: Transactions
- [Transaction-TxCoordinator](Transaction-TxCoordinator) — 2PC coordinator

### Modules: Durability
- [WAL](WAL) — write-ahead log
- [Checkpoint](Checkpoint) — snapshots
- [Recovery](Recovery) — crash recovery

### References
- [gRPC-API](gRPC-API) — full API reference
- [Build-Deploy](Build-Deploy) — build, run, Docker

### Design Decisions
- [Design-MVCC-Transactions](Design-MVCC-Transactions) — ACID, MVCC, 2PC, OCC, isolation levels
- [Design-Binary-Values](Design-Binary-Values) — why `vector<byte>` rather than `string`

## Project Statistics

| Metric | Value |
|---------|----------|
| LOC | ~12 600 |
| Source files | 42 |
| CMake modules | 12 |
| gRPC RPC | 7 |
| TaskType variants | 22 |
| GTest executables | 13 |
| Language | C++20 |
