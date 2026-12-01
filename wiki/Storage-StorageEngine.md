# Storage-StorageEngine — MVCC storage

## What it is

`StorageEngine` (`src/storage/storage_engine.h`) is a per-core data store supporting Multi-Version Concurrency Control (MVCC). Each core owns one `StorageEngine` instance managing its key partition.

## Why it is needed

In the thread-per-core architecture, each key belongs to exactly one core (`hash(key) % num_cores`). `StorageEngine` provides:

- **Snapshot Isolation** — transactions read a consistent snapshot of data at `snapshot_ts`;
- **Write intents** — uncommitted writes are visible only to their own transaction;
- **OCC validation** — optimistic conflict checking at `PREPARE`;
- **Garbage collection** — cleanup of obsolete versions based on a watermark.

Data is not shared between cores through locks — each `StorageEngine` runs single-threaded on its own core.

## How it works

### Data structures

#### `VersionedValue` — one value version

```cpp
struct VersionedValue {
    uint64_t commit_ts{0};       // Commit timestamp (0 = intent)
    BinaryValue value;            // Value
    uint64_t tx_id{0};           // Owning transaction ID (0 = committed)
    bool is_intent{false};       // true = uncommitted write intent
    bool is_deleted{false};      // true = tombstone (deletion)
};
```

#### Internal `StorageEngine` structures

```cpp
// Simple KV for non-transactional operations
std::unordered_map<std::string, BinaryValue> data_;

// MVCC version chains: key → [oldest_version, ..., newest_version]
std::unordered_map<std::string, std::vector<VersionedValue>> versions_;

// Intent index: tx_id → {keys with intents}
std::unordered_map<uint64_t, std::unordered_set<std::string>> tx_intents_;

// Read set: tx_id → {read keys} (mutable for const MvccGet)
mutable std::unordered_map<uint64_t, std::unordered_set<std::string>> tx_read_set_;
```

### Version chain lifecycle

```mermaid
graph TD
    subgraph "Empty key"
        E["versions_['key'] = ∅"]
    end

    subgraph "After WriteIntent(tx=1)"
        I1["[{commit_ts:0, tx_id:1, is_intent:true, value:'A'}]"]
    end

    subgraph "After CommitTransaction(tx=1, commit_ts=100)"
        C1["[{commit_ts:100, tx_id:0, is_intent:false, value:'A'}]"]
    end

    subgraph "After WriteIntent(tx=2) + CommitTransaction(tx=2, commit_ts=200)"
        C2["[{commit_ts:100, value:'A'}, {commit_ts:200, value:'B'}]"]
    end

    subgraph "After GarbageCollect(watermark=150)"
        GC["[{commit_ts:200, value:'B'}]"]
    end

    E -->|"WriteIntent(tx=1)"| I1
    I1 -->|"Commit(tx=1, ts=100)"| C1
    C1 -->|"Write+Commit(tx=2, ts=200)"| C2
    C2 -->|"GC(watermark=150)"| GC
```

### MVCC read algorithm (Snapshot Isolation)

```mermaid
flowchart TD
    START["MvccGet(key, snapshot_ts, tx_id)"] --> FIND["Find the version chain for key"]
    FIND --> EMPTY{"Is the chain<br/>empty?"}
    EMPTY -->|Yes| NOT_FOUND["return {found: false}"]
    EMPTY -->|No| SCAN["Scan from the end (newest → oldest)"]
    SCAN --> CHECK["Current version v"]
    CHECK --> IS_OWN{"v.is_intent &&<br/>v.tx_id == tx_id?"}
    IS_OWN -->|Yes| RETURN_OWN["return v.value (own write)"]
    IS_OWN -->|No| IS_FOREIGN{"v.is_intent &&<br/>v.tx_id ≠ tx_id?"}
    IS_FOREIGN -->|Yes| NEXT["Skip, next version"]
    IS_FOREIGN -->|No| IS_VISIBLE{"v.commit_ts ≤<br/>snapshot_ts?"}
    IS_VISIBLE -->|Yes| RETURN_COMMITTED["Record key in read_set<br/>return v.value"]
    IS_VISIBLE -->|No| NEXT
    NEXT --> MORE{"More<br/>versions?"}
    MORE -->|Yes| CHECK
    MORE -->|No| NOT_FOUND
```

**Key invariant**: a transaction's own intents are always visible to it, regardless of `snapshot_ts`.

### Write-write conflict detection

```mermaid
flowchart TD
    START["WriteIntent(key, value, tx_id)"] --> CHAIN["Get the version chain"]
    CHAIN --> TOP{"Does a top<br/>version exist?"}
    TOP -->|No| APPEND["Append intent to the chain<br/>return OK"]
    TOP -->|Yes| IS_INTENT{"Top version<br/>is_intent?"}
    IS_INTENT -->|No| APPEND
    IS_INTENT -->|Yes| SAME_TX{"Does tx_id<br/>match?"}
    SAME_TX -->|Yes| UPDATE["Update value in the existing intent<br/>return OK"]
    SAME_TX -->|No| CONFLICT["return WRITE_CONFLICT"]
```

## Public API

### Non-transactional operations

```cpp
void Set(const std::string& key, BinaryValue value);
// Unconditional write to the data_ map.

[[nodiscard]] std::optional<BinaryValue> Get(const std::string& key) const;
// Read from the data_ map. nullopt if the key is not found.

void Delete(const std::string& key);
// Delete from the data_ map.

[[nodiscard]] std::size_t Size() const noexcept;
// Number of keys in the data_ map.
```

### MVCC read

```cpp
[[nodiscard]] MvccReadResult MvccGet(const std::string& key,
                                     uint64_t snapshot_ts,
                                     uint64_t tx_id) const;
```

Returns:
```cpp
struct MvccReadResult {
    bool found{false};       // A visible version was found
    BinaryValue value;        // Value (empty if !found)
    bool is_deleted{false};  // The version is a tombstone
};
```

### MVCC write (intent)

```cpp
WriteIntentResult WriteIntent(const std::string& key,
                              BinaryValue value,
                              uint64_t tx_id);
```

Returns:
```cpp
enum class WriteIntentResult : uint8_t {
    OK,              // Intent created/updated
    WRITE_CONFLICT,  // Another transaction already has an intent on this key
};
```

### Conflict tracking for retry-backoff

```cpp
uint32_t NoteWriteIntentOutcome(uint64_t tx_id, WriteIntentResult result);
```

Called by the caller (`KvExecutor`) immediately after `WriteIntent`. Maintains a per-tx counter `conflict_streaks_["tx_id"]` of consecutive write-write conflicts:
- `result == OK` → the counter for `tx_id` is reset, returns `0`;
- `result == WRITE_CONFLICT` → the counter is incremented and the new value is returned.

The value is used by `KvExecutor` to calculate `retry_after_ms` (`core/backoff.h::ComputeBackoffMs`) — see the “Priority + retry-backoff” section in [[Design-MVCC-Transactions]]. This **does not resolve** the conflict itself — `WriteIntent` remains purely no-wait; the counter affects only the backoff hint returned to the client.

The counter for `tx_id` is also cleared in `CommitTransaction` and `AbortTransaction` (before the early return for a transaction with no intents — otherwise, a tx that never acquired any intent would leave a dangling entry in the map forever).

### Transaction finalization

```cpp
void CommitTransaction(uint64_t tx_id, uint64_t commit_ts);
// Promotes all transaction intents to committed versions with commit_ts.
// is_intent → false, commit_ts → specified value, tx_id → 0.
// Also clears conflict_streaks_[tx_id].

void AbortTransaction(uint64_t tx_id);
// Removes all transaction intents from version chains.
// Also clears conflict_streaks_[tx_id].
```

### OCC validation (2PC Prepare)

```cpp
[[nodiscard]] PrepareResult ValidatePrepare(uint64_t tx_id) const;
```

Returns:
```cpp
struct PrepareResult {
    bool can_commit{false};  // All intents are in place
    std::string reason;      // Rejection reason (empty if can_commit)
};
```

Checks for each key in `tx_intents_[tx_id]`:
1. The version chain exists;
2. The top version is an intent;
3. The intent belongs to this transaction (has not been replaced).

### Garbage Collection

```cpp
size_t GarbageCollect(uint64_t watermark);
// Removes committed versions with commit_ts < watermark.
// ALWAYS retains the latest committed version of each key.
// Removes a tombstone if it is the only version and commit_ts < watermark.
// Returns the number of removed versions.
```

### Utilities

```cpp
[[nodiscard]] const std::unordered_set<std::string>* GetReadSet(uint64_t tx_id) const;
// Read set for conflict detection (used by TxCoordinator).

void ForEachLatestCommitted(
    std::function<void(const std::string& key, const BinaryValue& value,
                       uint64_t commit_ts, bool is_deleted)> callback) const;
// Iterates over all keys with their latest committed version.
// Used for checkpointing and repartition.

void RestoreCommitted(const std::string& key, BinaryValue value,
                      uint64_t commit_ts, bool is_deleted);
// Adds a committed version to the version chain.
// Used during recovery from a checkpoint.

void Clear();
// Clears all data, versions, intents, and read sets.
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Execution-KvExecutor](Execution-KvExecutor) | Calls Get/Set/MvccGet/WriteIntent/CommitTransaction/AbortTransaction |
| [Checkpoint](Checkpoint) | `ForEachLatestCommitted()` when writing a snapshot; `RestoreCommitted()` when loading |
| [Recovery](Recovery) | `RecoverCore()` replays WAL through WriteIntent/CommitTransaction/AbortTransaction |
| [Router](Router) | Each Router has a callback to the local KvExecutor → StorageEngine |

## See also

- [Execution-KvExecutor](Execution-KvExecutor) — dispatching operations to StorageEngine
- [Transaction-TxCoordinator](Transaction-TxCoordinator) — 2PC coordination using ValidatePrepare
- [WAL](WAL) — write-ahead log before StorageEngine mutations
- [Checkpoint](Checkpoint) — serializing StorageEngine into a snapshot
- [Transaction-Flow](Transaction-Flow) — complete transaction path through 2PC
