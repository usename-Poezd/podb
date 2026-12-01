# Transaction-Flow — Transaction path

## What it is

The complete end-to-end transaction flow through 2PC: Begin → Execute → Commit (Prepare → Vote → Finalize).

## Complete sequence diagram

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GH as GrpcHandler
    participant TC as TxCoordinator
    participant R as Router
    participant KV1 as KvExecutor<br/>(Core 1)
    participant SE1 as StorageEngine<br/>(Core 1)
    participant KV3 as KvExecutor<br/>(Core 3)
    participant SE3 as StorageEngine<br/>(Core 3)

    Note over C,SE3: === BEGIN phase ===
    C->>GH: BeginTransaction("SNAPSHOT")
    GH->>TC: TX_BEGIN_REQUEST
    TC->>TC: tx_id=42, snapshot_ts=1000
    TC->>TC: WAL: TX_BEGIN
    TC-->>GH: TX_BEGIN_RESPONSE
    GH-->>C: tx_id=42, snapshot_ts=1000

    Note over C,SE3: === EXECUTE phase ===
    C->>GH: Execute(tx=42, GET, "keyA")
    GH->>TC: TX_EXECUTE_GET_REQUEST
    TC->>R: RouteTask (hash("keyA") → Core 1)
    R->>KV1: PushTask → Execute
    KV1->>SE1: MvccGet("keyA", snap=1000, tx=42)
    SE1-->>KV1: found=true, value
    KV1-->>TC: TX_EXECUTE_RESPONSE
    TC-->>GH: response
    GH-->>C: found=true, value

    C->>GH: Execute(tx=42, SET, "keyB", newValue)
    GH->>TC: TX_EXECUTE_SET_REQUEST
    TC->>R: RouteTask (hash("keyB") → Core 3)
    R->>KV3: PushTask → Execute
    KV3->>SE3: WriteIntent("keyB", newValue, tx=42)
    KV3->>KV3: WAL: INTENT
    SE3-->>KV3: OK
    KV3-->>TC: TX_EXECUTE_RESPONSE (success)
    TC->>TC: participant_cores += {3}
    TC-->>GH: response
    GH-->>C: success=true

    Note over C,SE3: === COMMIT phase (2PC) ===
    C->>GH: Commit(tx=42)
    GH->>TC: TX_COMMIT_REQUEST
    TC->>TC: state → PREPARING

    Note over TC,SE3: --- Prepare ---
    par
        TC->>KV3: TX_PREPARE_REQUEST (direct-to-core)
    end
    KV3->>SE3: ValidatePrepare(tx=42)
    SE3-->>KV3: can_commit=true
    KV3->>KV3: WAL: PREPARE + Sync()
    KV3-->>TC: TX_PREPARE_RESPONSE (YES)

    Note over TC,SE3: --- Decision ---
    TC->>TC: All YES → commit_ts=1001
    TC->>TC: WAL: Append(COMMIT_DECISION) — without Sync()
    TC->>TC: state → COMMITTED, staged in pending_group_commits_
    Note over TC: ⏱ group commit: up to 1ms wait,<br/>then one Sync() for the entire batch
    TC->>TC: FlushPendingCommits(): Sync()

    Note over TC,SE3: --- Finalize ---
    par
        TC->>KV3: TX_FINALIZE_COMMIT_REQUEST(commit_ts=1001)
    end
    KV3->>KV3: WAL: COMMIT_FINALIZE
    KV3->>SE3: CommitTransaction(tx=42, ts=1001)
    Note over SE3: intent → committed version
    KV3-->>TC: TX_FINALIZE_COMMIT_RESPONSE

    TC-->>GH: TX_COMMIT_RESPONSE (success)
    GH-->>C: success=true
```

## Step-by-step description

### 1. Begin

The client calls `BeginTransaction` (optionally with `priority`). [TxCoordinator](Transaction-TxCoordinator) on Core 0:
- assigns `tx_id` (auto-increment);
- assigns `snapshot_ts` (auto-increment);
- assigns `priority` (from the request, or `kTxPriorityNormal` by default — see [[Design-MVCC-Transactions]]);
- creates a `TxRecord` with state=ACTIVE;
- writes `TX_BEGIN` to Core 0's WAL;
- returns `tx_id`, `snapshot_ts`, and the actually assigned `priority` to the client.

### 2. Execute

For each operation within the transaction:

**GET**: routed to the owner core → `MvccGet(key, snapshot_ts, tx_id)`:
- Sees its own intents (read-your-own-writes);
- Sees committed versions ≤ snapshot_ts;
- Does not see other transactions' intents.

**SET**: TxCoordinator inserts the transaction's `priority` into the task and routes it to the owner core → `WriteIntent(key, value, tx_id)`:
- Creates an uncommitted intent;
- If another transaction already has an intent → `WRITE_CONFLICT`; the owner core calculates `retry_after_ms` from the conflict streak and `priority` (see below);
- INTENT is written to WAL (only on success);
- TxCoordinator adds the core to `participant_cores`.

### 3. Commit — Prepare phase

TxCoordinator sends `TX_PREPARE_REQUEST` to each participant core.

Each participant:
1. `StorageEngine.ValidatePrepare(tx_id)` — checks that all intents are in place;
2. WAL: writes PREPARE;
3. `WAL.Sync()` — **fdatasync** ensures durability before voting;
4. Returns YES or NO.

### 4. Commit — Decision phase

TxCoordinator collects votes:
- **All YES** → assigns `commit_ts`, writes `COMMIT_DECISION` to WAL (`Append`, without an immediate `Sync()`),
  defers finalize in `pending_group_commits_`. The actual `Sync()` (one for all transactions accumulated since
  the previous call) is performed by periodic `FlushPendingCommits()` — **group commit**, see
  [Transaction-TxCoordinator § Group commit](Transaction-TxCoordinator#group-commit--fsync-batching). Finalize
  (step 5) does not begin before this `Sync()` completes — the client cannot learn of a successful commit before
  actual durability;
- **At least one NO** → writes `ABORT_DECISION` to WAL (without `Sync()` — not part of group commit, see below).

### 5. Commit — Finalize phase

TxCoordinator sends `TX_FINALIZE_COMMIT_REQUEST` or `TX_FINALIZE_ABORT_REQUEST`.

**On COMMIT**: the participant calls `CommitTransaction(tx_id, commit_ts)` — intents are promoted to committed versions.

**On ABORT**: the participant calls `AbortTransaction(tx_id)` — intents are removed.

### 6. Response

Once all participants acknowledge finalize → the response is returned to the client.

## Rollback

```mermaid
sequenceDiagram
    participant C as Client
    participant TC as TxCoordinator
    participant P as Participants

    C->>TC: Rollback(tx_id)
    TC->>TC: state → ABORTED
    TC->>TC: WAL: ABORT_DECISION
    TC->>P: TX_FINALIZE_ABORT_REQUEST
    P->>P: AbortTransaction(tx_id)
    P-->>TC: TX_FINALIZE_ABORT_RESPONSE
    TC-->>C: success=true
```

## Conflict scenarios

### Write-Write conflict

```
Tx1: WriteIntent("key", "A", tx_id=1) → OK
Tx2: WriteIntent("key", "B", tx_id=2) → WRITE_CONFLICT
     → Execute response: success=false, error="write_write_conflict", retry_after_ms=N
```

Detected **immediately** at Execute, not at Commit. Resolved using no-wait — the first intent wins; the transaction's age/priority does not change the outcome.

`retry_after_ms` is a hint to the client (exponential backoff with jitter, scaled by the transaction's `priority`), not a guarantee that a retry will succeed. For details and limitations of this mechanism, see [[Design-MVCC-Transactions]], “Priority + retry-backoff”.

### Stale transaction

```
Tx started → client disappeared → no heartbeat → 30s timeout
→ ReapStaleTransactions() → state=ABORTED → FINALIZE_ABORT
```

## WAL records in the transaction context

| Phase | Component | WAL record | Sync? |
|------|-----------|-----------|-------|
| Begin | TxCoordinator (Core 0) | TX_BEGIN | No |
| Execute SET | KvExecutor (owner core) | INTENT | No |
| Prepare YES | KvExecutor (owner core) | PREPARE | **Yes** (immediate, not batched) |
| Decision (commit) | TxCoordinator (Core 0) | COMMIT_DECISION | **Yes, but batched** — group commit, up to 1ms, one `Sync()` for several transactions at once |
| Decision (abort) | TxCoordinator (Core 0) | ABORT_DECISION | No |
| Finalize | KvExecutor (owner core) | COMMIT/ABORT_FINALIZE | No |

## See also

- [Request-Flow](Request-Flow) — non-transactional request flow
- [Transaction-TxCoordinator](Transaction-TxCoordinator) — coordinator details
- [Storage-StorageEngine](Storage-StorageEngine) — MVCC mechanics
- [gRPC-API](gRPC-API) — transactional method API
- [Recovery](Recovery) — recovery of in-doubt transactions
