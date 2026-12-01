# podb

> Thread-per-core in-memory key-value engine in C++20 with MVCC, 2PC transactions, WAL durability and crash recovery.

`podb` is a key-value engine where each CPU core owns its data partition, and external clients communicate with the system over gRPC. Within the process, requests are not forwarded through a second gRPC call: they become an internal `Task`, are routed by `hash(key) % num_cores`, execute on the owner core and return as a response task.

The project binary is `db_engine`. Dependencies: `gRPC`, `Protobuf`, `asio-grpc`, `concurrentqueue`, `Boost`, `jemalloc` (via `vcpkg`).

## Features

- **Non-transactional `Get` / `Set`** with hash-based routing between cores;
- **MVCC (Multi-Version Concurrency Control)** — version chains, snapshot isolation, write intents;
- **2PC transactions** — Begin → Execute → Prepare → Commit/Abort via TxCoordinator;
- **Per-core WAL** — write-ahead log with CRC32c (SSE4.2 hardware acceleration);
- **Checkpoint snapshots** — atomic writes of per-core snapshots (write-tmp-rename-fsync);
- **Crash recovery** — recovery from snapshot + WAL replay, resolution of in-doubt transactions;
- **Repartitioning** — offline data redistribution when the core count changes;
- **MVCC Garbage Collection** — cleanup of obsolete versions by watermark;
- **Stale transaction cleanup** — reaper with lease timeout (30s) and stuck detection (10s);
- **Lock-free inter-core transport** — `ConcurrentQueue + eventfd`, drain-on-wake;
- **CPU affinity** — pinning each worker thread to a hardware core.

## Quick Start

### 1. Dependencies

The project expects `vcpkg`. If `VCPKG_ROOT` is not set, `Makefile` uses `/opt/vcpkg`.

### 2. Build and Run

```bash
make configure    # CMake + vcpkg, export compile_commands.json
make build        # Parallel build
make test         # Run GTest tests (13 executables)

./build/db_engine --cores 4 --port 9906 --data-dir ./data
```

### 3. Docker

```bash
make docker-build
make docker-run   # --privileged for CPU affinity
```

### 4. CLI Arguments

| Argument | Default | Description |
|----------|-------------|----------|
| `--cores` | `min(2, hw_concurrency)` | Number of cores |
| `--port` | `9906` | gRPC TCP port |
| `--data-dir` | `./data` | WAL and snapshots directory |
| `--repartition-on-recovery` | `false` | Allow offline repartitioning |

## Architecture

```mermaid
graph TD
    Client["gRPC Client"]

    subgraph "Core 0 — Ingress"
        GH["GrpcHandler"]
        RT["RequestTracker"]
        CD["CoreDispatcher"]
        TC["TxCoordinator"]
        R0["Router"]
        KV0["KvExecutor"]
        S0["StorageEngine"]
        W0["WalWriter"]
    end

    subgraph "Core 1..N — Workers"
        R1["Router"]
        KV1["KvExecutor"]
        S1["StorageEngine"]
        W1["WalWriter"]
    end

    Client -->|gRPC| GH
    GH --> RT --> CD
    CD --> R0 & TC
    TC --> R0
    R0 --> KV0 --> S0 & W0
    R0 -.->|"queue + eventfd"| R1
    R1 --> KV1 --> S1 & W1
```

### Layers

| Layer | Component | Purpose |
|------|-----------|-----------|
| Protocol | GrpcHandler | gRPC ↔ Task conversion |
| Async | RequestTracker | Request/response correlation |
| Dispatch | CoreDispatcher | Routing by task type |
| Transaction | TxCoordinator | 2PC coordination |
| Routing | Router | `hash(key) % num_cores` |
| Transport | Worker | ConcurrentQueue + eventfd |
| Execution | KvExecutor | Dispatch by TaskType |
| Storage | StorageEngine | Per-core MVCC store |
| Durability | WAL + Checkpoint | Write-ahead log + snapshots |
| Recovery | RecoveryManager | Crash recovery + repartitioning |

### Request Flow

```
Client → GrpcHandler (Core 0)
  → RequestTracker.AllocSlot() → request_id
  → CoreDispatcher.Dispatch() → Router.RouteTask()
    → local: KvExecutor.Execute() → StorageEngine
    → remote: Worker.PushTask() → owner core → KvExecutor
  → response → Worker.PushTask() → Core 0
  → CoreDispatcher → RequestTracker.Fulfill() → GrpcHandler → Client
```

### Transaction Flow (2PC)

```
Client → BeginTransaction → TxCoordinator → tx_id + snapshot_ts
Client → Execute(tx_id, op, key, val) → Router → owner core → StorageEngine
Client → Commit(tx_id)
  → PREPARE on all participant cores → ValidatePrepare → YES/NO
  → All YES: COMMIT_DECISION → FINALIZE_COMMIT → CommitTransaction
  → Any NO: ABORT_DECISION → FINALIZE_ABORT → AbortTransaction
```

## Project Structure

```
podb/
├── proto/service.proto        # gRPC API (7 RPC)
├── src/
│   ├── main.cpp               # Composition root
│   ├── api/                   # Generated protobuf/gRPC (DO NOT EDIT)
│   ├── core/                  # Worker, Task, CoreDispatcher, SlabAllocator, Clock, Types
│   ├── async/                 # RequestTracker
│   ├── router/                # Router (hash-based routing)
│   ├── execution/             # KvExecutor
│   ├── storage/               # StorageEngine (MVCC)
│   ├── handlers/              # GrpcHandler + ProtoConvert
│   ├── transaction/           # TxCoordinator (2PC)
│   ├── wal/                   # WalWriter/Reader/Record + CRC32c
│   ├── checkpoint/            # CheckpointWriter/Reader
│   └── recovery/              # RecoveryManager
├── tests/                     # 13 GTest executables
├── wiki/                      # Wiki documentation by module
├── CMakeLists.txt             # C++20, -O3, vcpkg toolchain
├── Makefile                   # configure/build/test/proto/docker
└── vcpkg.json                 # Dependencies
```

## Invariants

1. **Core 0** is the sole ingress (gRPC).
2. **`reply_to_core`** always points to Core 0 for external RPCs.
3. **No gRPC hop between cores** — only queue + eventfd.
4. **One key belongs to exactly one core** (deterministic hash).
5. **TxCoordinator** runs only on Core 0.
6. **2PC**: prepare all → decision → finalize all.
7. **WAL is written before mutating** StorageEngine (write-ahead guarantee).
8. **Generation-based request ID** prevents ABA.
9. **Core 0 waits for readiness** of all cores before starting gRPC.
10. **Graceful shutdown**: SIGINT/SIGTERM → stop workers → join threads.

## Documentation

Full wiki documentation for each module with Mermaid diagrams: **[wiki/Home.md](wiki/Home.md)**

Design decisions are described in the wiki: [MVCC and transactions](wiki/Design-MVCC-Transactions.md), [Binary values](wiki/Design-Binary-Values.md).

## Testing

13 GTest executables cover: MVCC storage, WAL, checkpoint, recovery, repartitioning, 2PC transactions, GC, stale tx cleanup.

```bash
make test
```

## License

The project is under development.
