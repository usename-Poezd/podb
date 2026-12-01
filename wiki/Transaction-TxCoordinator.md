# Transaction-TxCoordinator — Transaction coordinator

## What it is

`TxCoordinator` (`src/transaction/tx_coordinator.h`, `src/transaction/tx_coordinator.cpp`) is the Two-Phase Commit (2PC) coordinator on Core 0. It manages the complete transaction lifecycle: Begin → Execute → Prepare → Commit/Abort, plus stale transaction cleanup.

## Why it is needed

In a multi-key transaction, keys may belong to different cores:

```
key A → Core 1
key B → Core 3
key C → Core 2
```

A single component is needed that:
- creates `tx_id` and `snapshot_ts`;
- assigns `priority` (explicitly from the request or `kTxPriorityNormal` by default) — used only for the retry-backoff hint on write-write conflicts, see [[Design-MVCC-Transactions]];
- tracks participants (participant cores);
- coordinates 2PC: collects votes, makes the decision, sends finalize;
- manages stale transactions (lease expiration, stuck detection).

Core 0 is the natural candidate because it is already the sole ingress point.

## How it works

### Transaction state machine

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: HandleBegin()
    ACTIVE --> PREPARING: HandleCommit() (has participants)
    ACTIVE --> COMMITTED: HandleCommit() (no participants)
    ACTIVE --> ABORTED: HandleRollback()
    ACTIVE --> ABORTED: ReapStaleTransactions() (lease expired)

    PREPARING --> COMMITTED: All participants → YES
    PREPARING --> ABORTED: At least one → NO
    PREPARING --> ABORTED: ReapStaleTransactions() (stuck)

    COMMITTED --> [*]: Purge after 60s
    ABORTED --> [*]: Purge after 60s
```

### Data structures

```cpp
enum class TxState : uint8_t {
    ACTIVE,      // Transaction is executing
    PREPARING,   // PREPARE phase: waiting for votes
    COMMITTED,   // COMMIT decision made
    ABORTED,     // ABORT decision made
};

struct TxRecord {
    uint64_t tx_id;
    uint64_t snapshot_ts;
    uint64_t commit_ts;
    TxState state;
    std::unordered_set<int> participant_cores;  // Cores with intents
    uint32_t priority{kTxPriorityNormal};  // Only for retry-backoff, grants no right to displace an intent
    Clock::TimePoint created_time;
    Clock::TimePoint last_heartbeat_time;
};

struct PendingPrepare {
    uint64_t client_request_id;   // For the client response
    uint64_t tx_id;
    int remaining;                // Remaining votes
    bool any_no;                  // Whether any vote is a rejection
    Clock::TimePoint created_time;
};

struct PendingFinalize {
    uint64_t client_request_id;
    uint64_t tx_id;
    int remaining;                // Remaining ACKs
    bool is_commit;               // commit or abort
    Clock::TimePoint created_time;
};

// A commit whose WAL record has been appended (Append), but not yet synced —
// waiting for a group FlushPendingCommits(). See "Group commit" below.
struct PendingGroupCommit {
    PendingFinalize finalize;
    uint64_t commit_ts;
    std::unordered_set<int> participants;
};
```

### 2PC message flow

```mermaid
sequenceDiagram
    participant C as Client
    participant TC as TxCoordinator<br/>(Core 0)
    participant P1 as Participant<br/>(Core 1)
    participant P2 as Participant<br/>(Core 3)

    C->>TC: Commit(tx_id)
    Note over TC: state → PREPARING

    par Prepare phase
        TC->>P1: TX_PREPARE_REQUEST
        TC->>P2: TX_PREPARE_REQUEST
    end

    P1->>P1: ValidatePrepare()
    P1->>P1: WAL: PREPARE + Sync()
    P1-->>TC: TX_PREPARE_RESPONSE (YES)

    P2->>P2: ValidatePrepare()
    P2->>P2: WAL: PREPARE + Sync()
    P2-->>TC: TX_PREPARE_RESPONSE (YES)

    Note over TC: All YES → COMMIT
    TC->>TC: WAL: Append(COMMIT_DECISION) — without Sync()
    Note over TC: state → COMMITTED<br/>staged in pending_group_commits_
    Note over TC: ⏱ up to 1ms — waiting for group commit flush<br/>(see the section below)
    TC->>TC: FlushPendingCommits(): Sync() — one for the entire batch

    par Finalize phase
        TC->>P1: TX_FINALIZE_COMMIT_REQUEST
        TC->>P2: TX_FINALIZE_COMMIT_REQUEST
    end

    P1->>P1: WAL: COMMIT_FINALIZE
    P1->>P1: CommitTransaction()
    P1-->>TC: TX_FINALIZE_COMMIT_RESPONSE

    P2->>P2: WAL: COMMIT_FINALIZE
    P2->>P2: CommitTransaction()
    P2-->>TC: TX_FINALIZE_COMMIT_RESPONSE

    TC-->>C: CommitResponse(success=true)
```

### Group commit — fsync batching

**Problem.** Load testing (`bench/`) showed TX throughput hitting a flat ceiling of ~850-870 tx/s
regardless of client concurrency (32→512 threads), while `perf` profiling of Core 0 under load showed
low CPU utilization (~14%) with a hard throughput ceiling — a sign of blocking on I/O, not computation. The cause:
`HandlePrepareResponse` performed `wal_->Append(rec); wal_->Sync();` — one synchronous `fdatasync()` **per
transaction**, inline within the coordinator's single-threaded task loop. `1 / 870 tx/s ≈ 1.15ms` was the cost
of one `fdatasync()` on disk.

**Solution.** Instead of an immediate `Sync()` after `Append()`, the commit decision is placed in
`pending_group_commits_` (the WAL record is already in the page cache, but not yet durable — its finalize fan-out
is not started). A periodic timer on `workers[0]->GetIoContext()` (similar to `reaper_timer`, a 1ms interval,
the `kGroupCommitInterval` constant in `src/main.cpp`) calls `FlushPendingCommits()`, which performs **one**
`Sync()` for all transactions accumulated since the previous call, and only then sends
`TX_FINALIZE_COMMIT_REQUEST` for each of them.

```mermaid
flowchart LR
    subgraph "Before group commit"
        A1["tx A: Append+Sync"] --> A2["tx A: finalize"]
        B1["tx B: Append+Sync"] --> B2["tx B: finalize"]
        A2 --> B1
    end
```
```mermaid
flowchart LR
    subgraph "After group commit"
        C1["tx A: Append"] --> S["one Sync()<br/>for the entire batch"]
        C2["tx B: Append"] --> S
        S --> C3["tx A: finalize"]
        S --> C4["tx B: finalize"]
    end
```

**Durability invariant.** `TX_FINALIZE_COMMIT_REQUEST` fan-out (and therefore the path to the client ack through
`HandleFinalizeResponse` → `SendResponse`) occurs strictly AFTER this batch's `Sync()` — never before. The client cannot
learn of a successful commit before the sync covering its transaction actually completes: a crash before the flush simply
means that the transaction is unacknowledged and will correctly not be restored as `COMMITTED` during recovery (see
[Recovery](Recovery)).

**Fallback without WAL.** If `wal_ == nullptr` (e.g., in some unit tests), there is nothing to sync — the old
behavior is used: immediate fan-out right after `Append()`, without batching.

**Measured effect**: throughput +53…+72% (average +64%) at all `--threads 32…512` points, and it grows again
with load instead of plateauing; latency fell proportionally (~1.55–1.70×) — consistent with Little's Law at
unchanged client concurrency. `commit-only` latency remained nonzero and grows with load — confirming
that `fsync` still actually happens, but is shared across multiple transactions.

The batching window (1ms) is a hardcoded constant, not a CLI flag; the abort path (`ABORT_DECISION`) is not batched —
it did not call `Sync()` synchronously before either; this is a separate, unchanged part.

### Reaper — stale transaction cleanup

Runs every second via a timer on Core 0:

```mermaid
flowchart TD
    START["ReapStaleTransactions()"] --> SCAN["Scan tx_table_"]

    SCAN --> ACT{"state == ACTIVE &&<br/>now - last_heartbeat > 30s?"}
    ACT -->|Yes| ABORT_ACTIVE["state → ABORTED<br/>WAL: ABORT_DECISION<br/>Send FINALIZE_ABORT"]
    ACT -->|No| PREP{"state == PREPARING &&<br/>now - created > 10s?"}

    PREP -->|Yes| ABORT_PREP["Remove pending_prepare<br/>state → ABORTED<br/>WAL: ABORT_DECISION<br/>Send FINALIZE_ABORT"]
    PREP -->|No| FIN{"pending_finalize &&<br/>now - created > 10s?"}

    FIN -->|Yes| RESEND["Resend FINALIZE<br/>Reset created_time"]
    FIN -->|No| PURGE{"Terminal state &&<br/>!pending_finalize &&<br/>now - created > 60s?"}

    PURGE -->|Yes| REMOVE["Remove from tx_table_"]
    PURGE -->|No| DONE["Done"]
```

**Timeouts:**

| Parameter | Value | Description |
|----------|----------|----------|
| `lease_timeout` | 30s | ACTIVE transaction without a heartbeat |
| `stuck_timeout` | 10s | PREPARING or FINALIZE is stuck |
| Purge timeout | 60s | Terminal (COMMITTED/ABORTED) is purged from memory |

**Sentinel**: `kReaperSentinel = UINT64_MAX` — used as `client_request_id` for reaper-initiated finalize operations. When a finalize with the sentinel completes, no response is sent to the client.

### GC watermark

```cpp
uint64_t GetMinActiveSnapshot() const;
// Returns the minimum snapshot_ts among ACTIVE transactions.
// Used for MVCC garbage collection:
// versions with commit_ts < watermark can be removed.
```

### Recovery

```cpp
void LoadRecoveredState(
    std::unordered_map<uint64_t, TxRecord> recovered_tx_table,
    uint64_t next_tx_id,
    uint64_t next_snapshot_ts);
// Loads coordinator state from WAL replay.

void ResolveInDoubt(int num_cores);
// Resolves in-doubt transactions after a crash:
// COMMITTED → sends FINALIZE_COMMIT to all cores
// ACTIVE/PREPARING/ABORTED → sends FINALIZE_ABORT to all cores
```

## Public API

```cpp
class TxCoordinator {
public:
    TxCoordinator(Router& router,
                  std::function<void(uint64_t, Task)> resume_fn,
                  WalWriter* wal = nullptr,
                  Clock* clock = nullptr,
                  std::chrono::milliseconds lease_timeout = 30s,
                  std::chrono::milliseconds stuck_timeout = 10s);

    void HandleControl(Task task);
    // Dispatch: BEGIN/COMMIT/ROLLBACK/HEARTBEAT

    void HandleExecute(Task task);
    // TX_EXECUTE_GET/SET: validate tx → add snapshot_ts + priority → route

    void HandlePrepareResponse(Task task);
    // Collects YES/NO votes → COMMIT/ABORT decision

    void HandleFinalizeResponse(Task task);
    // Collects ACKs → client response

    void FlushPendingCommits();
    // Group commit: one Sync() for all commit decisions accumulated since
    // the previous call, instead of one fsync per transaction. Called
    // externally by a periodic timer (main.cpp, 1ms interval) —
    // TxCoordinator itself knows nothing about timing/io_context. No-op if nothing needs flushing.

    void ReapStaleTransactions();
    // Stale transaction cleanup (1s timer)

    [[nodiscard]] uint64_t GetMinActiveSnapshot() const;
    // Watermark for MVCC GC

    void LoadRecoveredState(...);
    void ResolveInDoubt(int num_cores);
};
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Core-CoreDispatcher](Core-CoreDispatcher) | Calls `HandleControl`, `HandleExecute`, `HandlePrepareResponse`, `HandleFinalizeResponse` |
| [Router](Router) | `RouteTask()` for TX_EXECUTE; `SendToCore()` for PREPARE/FINALIZE |
| [Handlers-GrpcHandler](Handlers-GrpcHandler) | `resume_fn_` returns the response through `ResumeCoroutine()` |
| [WAL](WAL) | `Append()` for TX_BEGIN, COMMIT/ABORT_DECISION; `Sync()` is batched through `FlushPendingCommits()` |
| [Core-Clock](Core-Clock) | `Now()` for timestamps and lease tracking |
| [Recovery](Recovery) | `RecoverCoordinator()` → `LoadRecoveredState()` → `ResolveInDoubt()` |
| `main.cpp` | Owns `commit_flush_timer` (1ms, `boost::asio::steady_timer` on `workers[0]->GetIoContext()`, modeled on `reaper_timer`) — periodically calls `FlushPendingCommits()` |

## See also

- [Transaction-Flow](Transaction-Flow) — complete end-to-end transaction flow
- [Storage-StorageEngine](Storage-StorageEngine) — MVCC store used by participant cores
- [Execution-KvExecutor](Execution-KvExecutor) — executing TX operations on the owner core
- [Recovery](Recovery) — coordinator recovery after a crash
- [Transaction-Flow](Transaction-Flow) — complete end-to-end transaction flow
