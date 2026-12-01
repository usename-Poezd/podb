# Execution-KvExecutor — Operation executor

## What it is

`KvExecutor` (`src/execution/kv_executor.h`) is the local operation execution layer on the owner core. It receives a Task, dispatches by type, calls StorageEngine and WAL, and constructs a response Task.

## Why it is needed

The separation between Router (where to send) and KvExecutor (what to execute) keeps each layer simple:
- Router does not know GET/SET/TX logic;
- KvExecutor does not know about routing and transport;
- StorageEngine does not know about Tasks and WAL.

KvExecutor is a thin dispatch layer connecting Task, StorageEngine, and WAL.

## How it works

### Dispatch by TaskType

```mermaid
flowchart TD
    START["Execute(request)"] --> TYPE{"task.type?"}

    TYPE -->|GET_REQUEST| GET["storage_.Get(key)<br/>→ GET_RESPONSE"]
    TYPE -->|SET_REQUEST| SET["storage_.Set(key, value)<br/>→ SET_RESPONSE"]

    TYPE -->|TX_EXECUTE_GET| MVCC_GET["storage_.MvccGet(key, snapshot_ts, tx_id)<br/>→ TX_EXECUTE_RESPONSE"]
    TYPE -->|TX_EXECUTE_SET| MVCC_SET["storage_.WriteIntent(key, value, tx_id)"]
    MVCC_SET --> NOTE["storage_.NoteWriteIntentOutcome(tx_id, result)<br/>→ conflict_streak"]
    NOTE --> WI_OK{"WriteIntent<br/>result?"}
    WI_OK -->|OK| WAL_INTENT["wal_.Append(INTENT)<br/>→ TX_EXECUTE_RESPONSE success"]
    WI_OK -->|WRITE_CONFLICT| CONFLICT["ComputeBackoffMs(streak, request.priority)<br/>→ TX_EXECUTE_RESPONSE<br/>error='write_write_conflict'<br/>retry_after_ms=..."]

    TYPE -->|TX_PREPARE_REQUEST| PREPARE["storage_.ValidatePrepare(tx_id)"]
    PREPARE --> PREP_OK{"can_commit?"}
    PREP_OK -->|Yes| WAL_PREP["wal_.Append(PREPARE)<br/>wal_.Sync()<br/>→ TX_PREPARE_RESPONSE yes"]
    PREP_OK -->|No| PREP_NO["→ TX_PREPARE_RESPONSE no"]

    TYPE -->|TX_FINALIZE_COMMIT| FIN_COMMIT["wal_.Append(COMMIT_FINALIZE)<br/>storage_.CommitTransaction(tx_id, commit_ts)<br/>→ TX_FINALIZE_COMMIT_RESPONSE"]
    TYPE -->|TX_FINALIZE_ABORT| FIN_ABORT["wal_.Append(ABORT_FINALIZE)<br/>storage_.AbortTransaction(tx_id)<br/>→ TX_FINALIZE_ABORT_RESPONSE"]

    TYPE -->|GC_REQUEST| GC["storage_.GarbageCollect(watermark)<br/>→ GC_RESPONSE"]
```

### Write-ahead guarantee

For each mutation, a WAL record is created **before** changing StorageEngine:

| Operation | WAL record | Sync? | Then StorageEngine |
|----------|-----------|-------|---------------------|
| TX_EXECUTE_SET | INTENT | No | WriteIntent() |
| TX_PREPARE (YES) | PREPARE | **Yes** (`fdatasync`) | — |
| TX_FINALIZE_COMMIT | COMMIT_FINALIZE | No | CommitTransaction() |
| TX_FINALIZE_ABORT | ABORT_FINALIZE | No | AbortTransaction() |

`Sync()` is called **only at PREPARE** — this ensures that all INTENT records and PREPARE itself are durably on disk before sending the YES-vote.

### Constructing the response

Each response Task inherits from the request:
- `request_id` — for correlation with the waiting coroutine;
- `reply_to_core` — where to send the response (always Core 0);
- `key` — echoed back;
- `tx_id` — for transactional operations.

### Retry-backoff on a write-write conflict

On `WRITE_CONFLICT`, the executor does not just return an error — it tells the client how long to wait before retrying:

1. `storage_.NoteWriteIntentOutcome(request.tx_id, result)` — increments the per-tx consecutive conflict counter (`conflict_streak`) on this owner-core;
2. `ComputeBackoffMs(conflict_streak, request.priority)` (`core/backoff.h`) — exponential backoff with jitter, inversely proportional to the transaction's `priority` (see [[Design-MVCC-Transactions]], section "Priority + retry-backoff");
3. The result is placed in `response.retry_after_ms` → reaches the client through `ExecuteResponse.retry_after_ms`.

`request.priority` is populated by the coordinator in `TxCoordinator::HandleExecute` from `TxRecord.priority` before routing — KvExecutor itself does not assign priority, only uses it.

This **does not change** the outcome of the conflict itself — `WriteIntent` remains no-wait. Backoff is only a hint for the client that reduces the likelihood of systematic livelock, not a guarantee of progress.

## Public API

```cpp
class KvExecutor {
public:
    KvExecutor(StorageEngine& storage, int core_id, WalWriter* wal = nullptr);
    // storage: reference to the per-core StorageEngine (non-owning)
    // core_id: core ID (for logging)
    // wal: optional WAL writer (nullptr = no durability)

    Task Execute(Task request);
    // Dispatch by request.type → call StorageEngine/WAL → response Task
};
```

### Logging

```
[Core 2] EXEC SET "user:1" size=64 → OK reply→Core 0
[Core 1] EXEC GET "user:1" → FOUND reply→Core 0
[Core 3] EXEC TX_SET "key" tx=5 → OK reply→Core 0
[Core 3] EXEC TX_SET "key" tx=7 → CONFLICT reply→Core 0  (retry_after_ms in the response, not in the log)
[Core 1] EXEC PREPARE tx=5 → YES
[Core 1] EXEC FIN_COMMIT tx=5 commit_ts=150
[Core 2] GC watermark=100 removed=3
```

These lines are printed through `PODB_VLOG(...)` (`src/core/verbose_log.h`), not bare `std::printf` — disabled by
default (the `--verbose` flag of `db_engine`, see [Build-Deploy § Logging](Build-Deploy#logging---verbose)).
Unconditional `printf` on every Execute was real hot-path overhead (~3% Core 0 CPU according to the `perf` profile), not
just debugging noise.

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Storage-StorageEngine](Storage-StorageEngine) | Calls all CRUD and MVCC methods |
| [WAL](WAL) | `Append()` for INTENT, PREPARE, FINALIZE; `Sync()` at PREPARE |
| [Router](Router) | The `local_execute` callback calls `Execute()` |
| [Core-Worker](Core-Worker) | Response is sent through `PushTask()` back to Core 0 |

## See also

- [Storage-StorageEngine](Storage-StorageEngine) — MVCC store called by KvExecutor
- [WAL](WAL) — write-ahead log for durability
- [Router](Router) — routing tasks to KvExecutor
- [Core-Task](Core-Task) — all TaskTypes handled in Execute()
