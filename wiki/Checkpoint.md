# Checkpoint — Data snapshots

## Overview

The `src/checkpoint/` module implements atomic saving and loading of per-core MVCC store snapshots. A snapshot is the serialized committed state of `StorageEngine` at a specific WAL LSN.

## Motivation

Without snapshots, recovery would replay the entire WAL from the beginning on every startup. With snapshots:

```
load snapshot → replay only the WAL tail after the snapshot LSN
```

This is critical for production systems with large data volumes and long WAL histories.

## How it works

### Atomic writes (write-tmp-rename-fsync)

```mermaid
sequenceDiagram
    participant CW as CheckpointWriter
    participant FS as File System

    CW->>FS: create core_0.snap.tmp
    CW->>FS: write header (44 bytes)
    CW->>FS: write entries (key/value/ts/deleted)
    CW->>FS: patch entry_count via pwrite()
    CW->>FS: compute CRC32c, patch header
    CW->>FS: fdatasync(tmp)
    CW->>FS: rename(tmp → core_0.snap)
    CW->>FS: fsync(directory)
    Note over CW,FS: If a crash occurs before rename →<br/>the old .snap remains valid
```

Guarantees:
- **Partial write safety**: data is written to `.tmp`; the main file is untouched until the final `rename`;
- **fdatasync()**: all data is on disk before `rename`;
- **fsync(dir)**: the `rename` itself is durably persisted;
- **Crash safety**: a crash during writing leaves `.tmp` orphaned; a crash during rename leaves the old file valid.

### Header format (44 bytes)

```
Offset  Size    Field          Description
[0-3]   4B      magic          0xDB534E50 (format identifier)
[4-7]   4B      version        1 (format version)
[8-11]  4B      core_id        ID of the core that owns the snapshot
[12-15] 4B      num_cores      Number of cores in the current topology
[16-23] 8B      layout_epoch   Topology epoch (incremented on repartition)
[24-31] 8B      wal_lsn        WAL LSN through which the snapshot is valid
[32-39] 8B      entry_count    Number of committed entries
[40-43] 4B      crc32c         Masked CRC32c of the header
```

### Entry format

The header is followed by `entry_count` consecutive entries:

```
Field       Size               Description
key_sz      4B (uint32_t)       Key length
key         key_sz bytes        Key
val_sz      4B (uint32_t)       Value length
value       val_sz bytes        Value (BinaryValue)
commit_ts   8B (uint64_t)       Commit timestamp
is_deleted  1B (uint8_t)        0 = live, 1 = tombstone
```

### Topology metadata

The header contains `num_cores` and `layout_epoch`, used during recovery for:
- **compatibility validation**: if `num_cores` has changed, repartition is required;
- **stale snapshot detection**: `layout_epoch` changes on every repartition.

```cpp
struct TopologyMeta {
    uint32_t num_cores;      // Number of cores
    uint64_t layout_epoch;   // Layout epoch
};
```

## Public API

### `CheckpointWriter`

```cpp
class CheckpointWriter {
public:
    static void Write(const StorageEngine& storage,
                      const std::string& path,
                      int core_id,
                      const TopologyMeta& topo,
                      uint64_t wal_lsn);
    // Atomically writes a snapshot of all committed versions from storage to path.
    // Uses the write-tmp-rename-fsync pattern.
    // Throws std::runtime_error on an I/O error.
};
```

### `CheckpointReader`

```cpp
struct SnapshotHeader {
    uint32_t core_id;        // Core ID
    uint32_t num_cores;      // Topology: number of cores
    uint64_t layout_epoch;   // Topology: epoch
    uint64_t wal_lsn;        // WAL LSN through which the snapshot is valid
    uint64_t entry_count;    // Number of entries
};

class CheckpointReader {
public:
    static std::optional<SnapshotHeader> ReadHeader(const std::string& path);
    // Reads and validates only the header (44 bytes).
    // Returns nullopt if the file does not exist, magic does not match,
    // or the CRC is invalid.

    static SnapshotHeader Load(const std::string& path, StorageEngine& storage);
    // Loads the full snapshot into StorageEngine.
    // Calls storage.RestoreCommitted() for each entry.
    // Throws std::runtime_error on error.
};
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Storage-StorageEngine](Storage-StorageEngine) | `ForEachLatestCommitted()` — iterates over committed data when writing; `RestoreCommitted()` — restores data when loading |
| [WAL](WAL) | `wal_lsn` in the header determines the LSN from which WAL replay starts after loading the snapshot |
| [Recovery](Recovery) | `RecoverCore()` loads the snapshot, then replays the WAL tail |
| [CRC32c](WAL) | Used for header integrity |

## See also

- [Recovery](Recovery) — how snapshots are used during recovery
- [WAL](WAL) — WAL files replayed on top of the snapshot
- [Storage-StorageEngine](Storage-StorageEngine) — the MVCC store being serialized/restored
