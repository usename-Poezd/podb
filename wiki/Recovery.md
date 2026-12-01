# Recovery — Crash recovery

## Overview

`RecoveryManager` (`src/recovery/recovery_manager.h`, `src/recovery/recovery_manager.cpp`) orchestrates crash recovery. It manages all recovery phases: topology validation, per-core recovery, coordinator recovery, and repartitioning.

## Motivation

After a crash, the system must:
- restore committed data from snapshot + WAL;
- resolve in-doubt transactions (PREPARE without a final decision);
- detect a change in the number of cores and redistribute data;
- start accepting requests only after recovery is complete.

## How it works

### Recovery phases

```mermaid
flowchart TD
    START["Start db_engine"] --> META["Read topology.meta"]
    META --> CHECK{"num_cores<br/>matches?"}
    CHECK -->|Yes| NORMAL["Normal recovery"]
    CHECK -->|No| FLAG{"--repartition-on-<br/>recovery?"}
    FLAG -->|No| FAIL["FAILURE: topology mismatch"]
    FLAG -->|Yes| REPART["Repartition recovery"]

    subgraph "Normal recovery"
        NORMAL --> RC["RecoverCore() × N cores"]
        RC --> RCOORD["RecoverCoordinator()"]
        RCOORD --> RESOLVE["ResolveInDoubt()"]
        RESOLVE --> TOPO["WriteTopologyMeta()"]
        TOPO --> SERVE["Start gRPC"]
    end

    subgraph "Repartition recovery"
        REPART --> ROLD["Recover old topology"]
        ROLD --> RESOLVE_OLD["Resolve old transactions"]
        RESOLVE_OLD --> REHASH["Rehash committed keys"]
        REHASH --> SNAP["Write fresh snapshots"]
        SNAP --> CLEAN["Delete old WAL/snap"]
        CLEAN --> TOPO2["WriteTopologyMeta()"]
        TOPO2 --> SERVE2["Start gRPC"]
    end
```

### Phase 1: RecoverCore (per-core)

Runs in parallel for each core:

1. Check whether `core_N.snap` exists;
2. If present → `CheckpointReader::Load()` → restore committed data;
3. Extract `wal_lsn` from the snapshot header;
4. Check whether `core_N.wal` exists;
5. If present → `WalReader::ReadAll(min_lsn = wal_lsn)`;
6. Replay only specific record types:

| WAL record type | Replay action |
|----------------|-------------------|
| `INTENT` | `storage.WriteIntent(key, value, tx_id)` |
| `COMMIT_FINALIZE` | `storage.CommitTransaction(tx_id, commit_ts)` |
| `ABORT_FINALIZE` | `storage.AbortTransaction(tx_id)` |
| `TX_BEGIN` | Skipped (handled by the coordinator) |
| `PREPARE` | Skipped |
| `COMMIT_DECISION` | Skipped (handled by the coordinator) |
| `ABORT_DECISION` | Skipped |
| `CHECKPOINT` | Skipped |

### Phase 2: RecoverCoordinator (Core 0)

Restores the transaction table from the Core 0 WAL:

```
For each record in core_0.wal:
  TX_BEGIN         → create TxRecord(state=ACTIVE, snapshot_ts)
  COMMIT_DECISION  → update state=COMMITTED, commit_ts
  ABORT_DECISION   → update state=ABORTED
```

**Post-processing**: any ACTIVE transaction (without COMMIT/ABORT_DECISION) → marked as ABORTED. This is a conservative policy: if the final decision is not recorded in WAL, the transaction cannot be committed.

### Phase 3: ResolveInDoubt

Sends finalize operations to all cores:

```
For each transaction in tx_table:
  COMMITTED → TX_FINALIZE_COMMIT_REQUEST to all cores
  ABORTED   → TX_FINALIZE_ABORT_REQUEST to all cores
```

### Crash scenarios

```mermaid
flowchart LR
    subgraph "Scenario A: Crash during Execute"
        A1["WAL: TX_BEGIN"] --> A2["WAL: INTENT (Core 1)"]
        A2 --> A3["❌ Crash"]
        A3 --> A4["Recovery: ACTIVE → ABORTED"]
        A4 --> A5["FINALIZE_ABORT → remove intent"]
    end

    subgraph "Scenario B: Crash during Finalize"
        B1["WAL: COMMIT_DECISION"] --> B2["❌ Crash"]
        B2 --> B3["Recovery: tx = COMMITTED"]
        B3 --> B4["FINALIZE_COMMIT → promote intents"]
    end

    subgraph "Scenario C: Corrupted WAL"
        C1["WAL: ...records..."] --> C2["Partial record"]
        C2 --> C3["WalReader: corrupted_tail_"]
        C3 --> C4["WalWriter: truncate → resume"]
    end
```

### Repartition

When `num_cores` has changed (with `--repartition-on-recovery`):

```mermaid
flowchart TD
    OLD["Old snapshots + WAL<br/>(old_num_cores)"] --> RECOVER["Recover old topology"]
    RECOVER --> RESOLVE["Resolve all transactions"]
    RESOLVE --> STREAM["Iterate committed keys"]
    STREAM --> REHASH["new_owner = hash(key) % new_num_cores"]
    REHASH --> NEW["New per-core StorageEngines"]
    NEW --> SNAP["Write fresh snapshots"]
    SNAP --> DEL["Delete old WAL files"]
    DEL --> TOPO["Write new topology.meta"]
```

**Example of key relocation:**

```
old_num_cores = 4, new_num_cores = 6

key "user:1"  → hash%4=1 (old Core 1)  → hash%6=5 (new Core 5)  ← moved
key "order:9" → hash%4=3 (old Core 3)  → hash%6=3 (new Core 3)  ← stayed
```

**Repartition invariants:**
1. No live traffic until completion;
2. In-flight transactions are resolved under the old topology;
3. Only committed state is transferred (not intents);
4. A fresh durability baseline is created (new snapshot/WAL);
5. `layout_epoch` is incremented.

### Files on disk

| File | Format | Description |
|------|--------|----------|
| `core_N.wal` | WAL records | Per-core write-ahead log |
| `core_N.snap` | Snapshot | Per-core committed state |
| `topology.meta` | 24 bytes | `num_cores` + `layout_epoch` + CRC32c |

**topology.meta format:**

```
[0-3]   magic          0xDB544F50
[4-7]   version        1
[8-11]  num_cores      uint32
[12-19] layout_epoch   uint64
[20-23] crc32c         uint32 (masked)
```

## Public API

```cpp
class RecoveryManager {
public:
    static void WriteTopologyMeta(const std::string& data_dir,
                                  const TopologyMeta& meta);
    static std::optional<TopologyMeta> ReadTopologyMeta(const std::string& data_dir);
    static std::string ValidateTopology(const std::string& data_dir, int configured_cores);

    static uint64_t RecoverCore(int core_id, const std::string& data_dir,
                                StorageEngine& storage);
    static RecoveredCoordinatorState RecoverCoordinator(const std::string& data_dir);

    static void Repartition(const std::string& data_dir,
                            uint32_t old_num_cores, uint32_t new_num_cores,
                            std::vector<std::unique_ptr<StorageEngine>>& new_storages);

    static std::string WalPath(const std::string& data_dir, int core_id);
    static std::string SnapPath(const std::string& data_dir, int core_id);
    static std::string TopologyPath(const std::string& data_dir);
};

struct RecoveredCoordinatorState {
    std::unordered_map<uint64_t, TxRecord> tx_table;
    uint64_t max_tx_id;
    uint64_t max_snapshot_ts;
};
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| `main.cpp` | Calls `ValidateTopology`, `RecoverCore`, `Repartition` at startup |
| [WAL](WAL) | `WalReader::ReadAll()` for replay |
| [Checkpoint](Checkpoint) | `CheckpointReader::Load()` / `CheckpointWriter::Write()` |
| [Storage-StorageEngine](Storage-StorageEngine) | `WriteIntent()`, `CommitTransaction()`, `AbortTransaction()`, `RestoreCommitted()` |
| [Transaction-TxCoordinator](Transaction-TxCoordinator) | `LoadRecoveredState()`, `ResolveInDoubt()` |

## See also

- [WAL](WAL) — format of WAL records used during replay
- [Checkpoint](Checkpoint) — snapshot file format
- [Transaction-TxCoordinator](Transaction-TxCoordinator) — coordinator recovery
- [Build-Deploy](Build-Deploy) — the `--repartition-on-recovery` flag
- [Design-MVCC-Transactions](Design-MVCC-Transactions) — recovery design when changing the number of cores
