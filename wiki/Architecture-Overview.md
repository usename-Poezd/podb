# Architecture-Overview — Architecture Overview

## What It Is

`podb` is an in-memory key-value engine in C++20 with a thread-per-core model, MVCC, 2PC transactions, WAL durability and crash recovery.

## High-Level Architecture

```mermaid
graph TD
    Client["gRPC Client"]

    subgraph "Core 0 — Ingress"
        GH["GrpcHandler<br/>(7 RPC)"]
        RT["RequestTracker<br/>(65536 slots)"]
        CD["CoreDispatcher"]
        TC["TxCoordinator<br/>(2PC)"]
        R0["Router"]
        KV0["KvExecutor"]
        S0["StorageEngine<br/>(MVCC)"]
        W0["WalWriter"]
    end

    subgraph "Core 1 — Worker"
        R1["Router"]
        KV1["KvExecutor"]
        S1["StorageEngine<br/>(MVCC)"]
        W1["WalWriter"]
    end

    subgraph "Core N — Worker"
        RN["Router"]
        KVN["KvExecutor"]
        SN["StorageEngine<br/>(MVCC)"]
        WN["WalWriter"]
    end

    Client -->|gRPC| GH
    GH --> RT
    GH --> CD
    CD --> R0
    CD --> TC
    CD --> GH
    TC --> R0
    R0 --> KV0
    KV0 --> S0
    KV0 --> W0

    R0 -->|"ConcurrentQueue<br/>+ eventfd"| R1
    R0 -->|"ConcurrentQueue<br/>+ eventfd"| RN

    R1 --> KV1
    KV1 --> S1
    KV1 --> W1

    RN --> KVN
    KVN --> SN
    KVN --> WN
```

## Architecture Layers

| # | Layer | Component | Purpose |
|---|------|-----------|-----------|
| 1 | **Protocol** | [GrpcHandler](Handlers-GrpcHandler) | gRPC ↔ Task conversion |
| 2 | **Async coordination** | [RequestTracker](Async-RequestTracker) | Request/response correlation |
| 3 | **Dispatch** | [CoreDispatcher](Core-CoreDispatcher) | Routing by task type |
| 4 | **Transaction** | [TxCoordinator](Transaction-TxCoordinator) | 2PC coordination |
| 5 | **Routing** | [Router](Router) | hash(key) % num_cores |
| 6 | **Transport** | [Worker](Core-Worker) | ConcurrentQueue + eventfd |
| 7 | **Execution** | [KvExecutor](Execution-KvExecutor) | Dispatch by TaskType |
| 8 | **Storage** | [StorageEngine](Storage-StorageEngine) | Per-core MVCC store |
| 9 | **Durability** | [WAL](WAL), [Checkpoint](Checkpoint) | Write-ahead log + snapshots |
| 10 | **Recovery** | [RecoveryManager](Recovery) | Crash recovery + repartitioning |

## Key Principles

### Thread-per-core

Each CPU core is a separate thread with its own event loop, storage engine, WAL and executor. There is no shared mutable state between cores. Lock-free queues are the only communication point.

### Sole Ingress

Core 0 is the sole entry point for external gRPC requests. Worker cores (1..N) handle only internal tasks.

### Hash-based key ownership

```
owner = std::hash<std::string>{}(key) % num_cores
```

A deterministic rule: all cores compute the same owner without coordination.

### Task — Unified Envelope

All messages between layers are [Task](Core-Task) instances with 22 operation types. A unified format simplifies routing, transport and dispatch.

## Runtime Invariants

1. Core 0 is the sole ingress. Only it accepts gRPC.
2. `reply_to_core` always points to Core 0 for external RPCs.
3. Worker cores do not serve gRPC.
4. No gRPC hop between cores — only queue + eventfd.
5. One key belongs to exactly one core.
6. Core 0 waits for all cores to be ready before starting gRPC.
7. TxCoordinator runs only on Core 0.
8. 2PC: prepare all → decision → finalize all.
9. WAL is written before mutating StorageEngine.
10. Generation-based request ID prevents ABA.

## Composition Root (`main.cpp`)

All dependency wiring takes place in `main.cpp` (252 lines):

```
Parse CLI → Create dirs → Topology check → Recovery/Repartition
→ Create StorageEngine × N → Create WalWriter × N → Create Worker × N
→ Create KvExecutor × N → Create Router × N
→ Deferred pointer pattern (GrpcHandler ↔ CoreDispatcher)
→ Create GrpcHandler → Create TxCoordinator → Create CoreDispatcher
→ Wire task_processors → Start workers → Readiness barrier
→ Resolve in-doubt transactions → Start reaper timer → Run Core 0
```

**Deferred pointer pattern**: GrpcHandler and CoreDispatcher have a circular dependency. It is resolved by capturing a pointer in a lambda; the pointer is assigned after both objects are created.

## Documentation Modules

### Core
- [Core-Task](Core-Task) — message envelope
- [Core-Worker](Core-Worker) — core runtime
- [Core-CoreDispatcher](Core-CoreDispatcher) — Core 0 dispatcher
- [Core-SlabAllocator](Core-SlabAllocator) — slot allocator
- [Core-Clock](Core-Clock) — time abstraction
- [Core-Types](Core-Types) — BinaryValue

### Data Modules
- [Storage-StorageEngine](Storage-StorageEngine) — MVCC store
- [Execution-KvExecutor](Execution-KvExecutor) — operation executor
- [Router](Router) — routing

### Protocol and Async
- [Handlers-GrpcHandler](Handlers-GrpcHandler) — gRPC handlers
- [Async-RequestTracker](Async-RequestTracker) — request correlation

### Transactions
- [Transaction-TxCoordinator](Transaction-TxCoordinator) — 2PC coordinator

### Durability
- [WAL](WAL) — write-ahead log
- [Checkpoint](Checkpoint) — snapshots
- [Recovery](Recovery) — crash recovery

### Reference
- [gRPC-API](gRPC-API) — API reference
- [Build-Deploy](Build-Deploy) — build and run

### Design Decisions
- [Design-MVCC-Transactions](Design-MVCC-Transactions) — transaction model design
- [Design-Binary-Values](Design-Binary-Values) — binary value design
