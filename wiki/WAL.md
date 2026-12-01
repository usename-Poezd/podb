# WAL — Write-Ahead Log

## Overview

The `src/wal/` module implements a per-core write-ahead log for durability. It includes four components:

- **`WalWriter`** — append-only writes with automatic LSN assignment;
- **`WalReader`** — sequential reads with corruption detection;
- **`WalRecord`** — binary record format with CRC32c;
- **`CRC32c`** — hardware-accelerated checksum.

## Motivation

Without WAL there is no durability (the D in ACID). The write-ahead principle:

```
1. Write the decision/change to WAL
2. fdatasync() WAL
3. Only then consider the change durable
4. Apply it to the in-memory StorageEngine
```

Per-core WAL (one file per core) fits the thread-per-core model perfectly:
- one writer per shard — no contention;
- no shared mutable log state between cores;
- recovery naturally splits across cores.

## How it works

### WAL record types

```
WalRecordType (uint8_t):
  TX_BEGIN          = 1    // Transaction start: snapshot_ts
  INTENT            = 2    // Write intent: key, value, is_deleted
  PREPARE           = 3    // 2PC prepare vote: vote_yes
  COMMIT_DECISION   = 4    // Commit decision: commit_ts
  ABORT_DECISION    = 5    // Abort decision
  COMMIT_FINALIZE   = 6    // Commit finalization: commit_ts
  ABORT_FINALIZE    = 7    // Abort finalization
  CHECKPOINT        = 8    // Checkpoint marker: snapshot_lsn
```

### Binary record format

```mermaid
graph LR
    subgraph "Header (32 bytes)"
        M["magic<br/>4B<br/>0xDB4C4F47"]
        RS["record_size<br/>4B"]
        L["lsn<br/>8B"]
        T["type<br/>1B"]
        P["padding<br/>3B"]
        TX["tx_id<br/>8B"]
        C["crc32c<br/>4B<br/>(masked)"]
    end
    subgraph "Payload (variable)"
        PL["type-specific<br/>data"]
    end
    M --- RS --- L --- T --- P --- TX --- C --- PL
```

**Detailed layout:**

```
Offset  Size    Field          Description
[0-3]   4B      magic          0xDB4C4F47 (WAL identifier)
[4-7]   4B      record_size    Full record size (header + payload)
[8-15]  8B      lsn            Log Sequence Number (monotonically increasing)
[16]    1B      type           WalRecordType (1-8)
[17-19] 3B      padding        Zero bytes
[20-27] 8B      tx_id          Transaction ID
[28-31] 4B      crc32c         Masked CRC32c of the entire record
```

**Payload by type:**

| Type | Payload | Size |
|-----|---------|--------|
| `TX_BEGIN` | `snapshot_ts` (uint64) | 8B |
| `INTENT` | `key_sz` (uint32) + `key` + `val_sz` (uint32) + `value` + `is_deleted` (uint8) | Variable |
| `PREPARE` | `vote_yes` (uint8) | 1B |
| `COMMIT_DECISION` | `commit_ts` (uint64) | 8B |
| `COMMIT_FINALIZE` | `commit_ts` (uint64) | 8B |
| `ABORT_DECISION` | — | 0B |
| `ABORT_FINALIZE` | — | 0B |
| `CHECKPOINT` | `snapshot_lsn` (uint64) | 8B |

### Write path

```mermaid
sequenceDiagram
    participant KV as KvExecutor
    participant WW as WalWriter
    participant FS as File System

    KV->>WW: Append(record)
    WW->>WW: record.lsn = current_lsn_++
    WW->>WW: Serialize() → bytes
    WW->>FS: ::write(fd_, bytes)

    Note over KV,FS: PREPARE requires Sync()
    KV->>WW: Sync()
    WW->>FS: ::fdatasync(fd_)
    Note over FS: All data is guaranteed to be on disk
```

**Sync semantics:**
- `Sync()` is called **only at PREPARE** — to guarantee durability before sending a YES vote;
- INTENT records are grouped and synced together with PREPARE;
- `fdatasync()` syncs data, but not necessarily file metadata.

**Coordinator-level group commit.** This describes the per-core WAL managed by `KvExecutor` (PREPARE on a
participant core). `TxCoordinator` has its own, separate Sync path on Core 0 for `COMMIT_DECISION`, and it is **batched**:
instead of `Append()+Sync()` for each transaction, the coordinator defers `Sync()` until the periodic
`FlushPendingCommits()` (1ms interval), which syncs all commit decisions accumulated since the previous flush at once.
The reason is that synchronous `fdatasync()` on every commit imposed a throughput ceiling of ~870 tx/s (measured
by `bench/` tests); batching increased it by ~64% without weakening durability. See
[Transaction-TxCoordinator § Group commit](Transaction-TxCoordinator#group-commit--fsync-batching) for details.

### Read and recovery path

```mermaid
flowchart TD
    START["WalReader::Next()"] --> READ_HDR["Read 32-byte header"]
    READ_HDR --> VALID_HDR{"Valid header?<br/>(size, offset)"}
    VALID_HDR -->|No| CORRUPT["corrupted_tail_ = true<br/>return nullopt"]
    VALID_HDR -->|Yes| READ_FULL["Read full record"]
    READ_FULL --> DESER["WalRecord::Deserialize()"]
    DESER --> CRC_OK{"CRC32c<br/>matches?"}
    CRC_OK -->|No| CORRUPT
    CRC_OK -->|Yes| ADVANCE["offset_ += record_size<br/>return record"]
```

### Handling a corrupted tail

When opening an existing WAL file, `WalWriter`:

1. Reads all records through `WalReader`;
2. If `HasCorruptedTail()` — truncates the file to `ValidOffset()` (the last complete record);
3. Calls `fdatasync()` to persist the truncation;
4. Continues from `max_lsn + 1`.

This guarantees that a partial write during a crash will not affect subsequent operations.

### CRC32c

**Hardware acceleration (SSE4.2):**
- Uses the `_mm_crc32_u64`, `_mm_crc32_u32`, `_mm_crc32_u8` intrinsics;
- Available on x86-64 with SSE4.2;
- ~10x faster than the software implementation for large buffers.

**Software fallback:**
- A 256-entry lookup table generated at compile time (`constexpr`);
- Castagnoli polynomial: `0x82F63B78`;
- Byte-by-byte processing.

**LevelDB-style masking:**

```cpp
uint32_t Crc32cMask(uint32_t crc);
// masked = ((crc >> 15) | (crc << 17)) + 0xa282ead8

uint32_t Crc32cUnmask(uint32_t masked);
// crc = rotate_right((masked - 0xa282ead8), 17)
```

Why masking is needed:
- Without masking, an all-zero block produces CRC = 0;
- Masking prevents false positives on uninitialized memory;
- The same approach is used in LevelDB and RocksDB.

## Public API

### `WalWriter`

```cpp
class WalWriter {
public:
    explicit WalWriter(const std::string& path);
    // Opens/creates a WAL file.
    // If the file exists, reads all records, truncates the corrupted tail,
    // and continues from max_lsn + 1.

    void Append(WalRecord record);
    // Assigns record.lsn = current_lsn_++
    // Serializes and writes to the file.

    void Sync();
    // fdatasync() — all Appends since the last Sync are on disk.

    uint64_t CurrentLsn() const noexcept;
    // The next LSN to be assigned.

    const std::string& Path() const noexcept;
    // Path to the WAL file.
};
```

### `WalReader`

```cpp
class WalReader {
public:
    explicit WalReader(const std::string& path);
    // Opens a WAL file for reading.

    std::optional<WalRecord> Next();
    // Reads the next record. nullopt on EOF or corruption.

    std::vector<WalRecord> ReadAll(uint64_t min_lsn = 0);
    // Reads all records with lsn > min_lsn.

    bool HasCorruptedTail() const noexcept;
    // true if an incomplete/corrupted record is detected.

    size_t ValidOffset() const noexcept;
    // Offset after the last valid record (for truncation).
};
```

### `WalRecord`

```cpp
struct WalRecord {
    WalRecordType type;
    uint64_t lsn{0};
    uint64_t tx_id{0};

    // Payload fields (populated according to type):
    uint64_t snapshot_ts{0};      // TX_BEGIN
    std::string key;               // INTENT
    BinaryValue value;             // INTENT
    bool is_deleted{false};        // INTENT
    bool vote_yes{false};          // PREPARE
    uint64_t commit_ts{0};        // COMMIT_DECISION, COMMIT_FINALIZE
    uint64_t snapshot_lsn{0};     // CHECKPOINT

    [[nodiscard]] std::vector<std::byte> Serialize() const;
    static std::optional<WalRecord> Deserialize(const std::byte* data, size_t size);
};
```

### CRC32c functions

```cpp
inline uint32_t Crc32c(const void* data, size_t size);     // Compute CRC32c
inline uint32_t Crc32cMask(uint32_t crc);                   // Mask
inline uint32_t Crc32cUnmask(uint32_t masked);              // Unmask
```

## Invariants

1. **LSN increases monotonically** — never reused or reset;
2. **LSN starts at 1** (not 0);
3. **Write-ahead guarantee** — write to WAL before mutating StorageEngine;
4. **Sync at PREPARE** — `fdatasync()` before sending a YES vote;
5. **Corrupted tails are truncated** — an incomplete record does not affect recovery;
6. **CRC32c on every record** — integrity is guaranteed.

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Execution-KvExecutor](Execution-KvExecutor) | Calls `Append()` for INTENT, PREPARE, COMMIT/ABORT_FINALIZE; `Sync()` at PREPARE |
| [Transaction-TxCoordinator](Transaction-TxCoordinator) | Calls `Append()` for TX_BEGIN, COMMIT/ABORT_DECISION; `Sync()` for COMMIT_DECISION is batched through `FlushPendingCommits()` (group commit), rather than performed for every transaction |
| [Recovery](Recovery) | `WalReader::ReadAll()` for replay during recovery |
| [Checkpoint](Checkpoint) | A CHECKPOINT record stores the snapshot LSN |

## See also

- [Recovery](Recovery) — WAL replay during crash recovery
- [Checkpoint](Checkpoint) — a snapshot that reduces WAL replay volume
- [Execution-KvExecutor](Execution-KvExecutor) — WAL integration points
- [Storage-StorageEngine](Storage-StorageEngine) — the MVCC store protected by WAL
