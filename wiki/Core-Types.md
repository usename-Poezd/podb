# Core-Types — Data types

## What it is

The file `src/core/types.h` defines the central data type for storing values throughout the system:

```cpp
using BinaryValue = std::vector<std::byte>;
```

It is the only type in the file, but it spans the entire architecture — from the gRPC protocol to the per-core storage engine.

## Why it is needed

Originally, `podb` stored values as `std::string`. This created semantic ambiguity:

- `std::string` visually looks like text, encouraging `c_str()`, `printf("%s", ...)`, and other text assumptions;
- values in a KV engine are arbitrary byte sequences, including `\0`;
- logging a binary payload as a string breaks the terminal and distorts output.

`BinaryValue = std::vector<std::byte>` solves this:

- **explicit binary semantics** — the type does not look like text;
- **contiguous storage** — data resides in a contiguous memory block;
- **standard container** — full STL support (iterators, `size()`, `data()`);
- **future compatibility** — easily adapted to an arena/blob-handle redesign.

## How it works

### Definition

```cpp
// src/core/types.h
#pragma once
#include <cstddef>
#include <vector>

namespace db {
using BinaryValue = std::vector<std::byte>;
}
```

### Invariants

1. **BinaryValue is opaque** — no code outside the protocol layer should interpret value as UTF-8 / C-string.
2. **BinaryValue can contain any byte sequence**, including `0x00`.
3. **Logging must not print value as text** — only its size and optionally a hex-preview.
4. **Key routing remains string-based** and is unaffected.
5. **The wire format uses protobuf `bytes`** for value fields.

### Conversion at the protocol boundary

The only place for conversion between protobuf `bytes` (represented in C++ as `std::string`) and `BinaryValue` is the gRPC handler:

```cpp
// src/handlers/proto_convert.h
inline BinaryValue FromProtoBytes(const std::string& bytes);
inline std::string ToProtoBytes(const BinaryValue& value);
```

## Public API

```cpp
namespace db {
    using BinaryValue = std::vector<std::byte>;
}
```

`BinaryValue` is a type alias; it has no methods of its own beyond those of the standard `std::vector<std::byte>`.

## Relationships with other modules

| Module | Where it is used |
|--------|-----------------|
| [Core-Task](Core-Task) | `Task::value` — request/response payload |
| [Storage-StorageEngine](Storage-StorageEngine) | `VersionedValue::value`, `Set()`, `Get()`, `MvccGet()` |
| [Execution-KvExecutor](Execution-KvExecutor) | Passes `BinaryValue` between Task and StorageEngine |
| [Handlers-GrpcHandler](Handlers-GrpcHandler) | Conversion of protobuf `bytes` ↔ `BinaryValue` |
| [WAL](WAL) | Serialization into WAL records (INTENT record payload) |
| [Checkpoint](Checkpoint) | Serialization into snapshot files |

## See also

- [Core-Task](Core-Task) — the internal message envelope that stores `BinaryValue`
- [Handlers-GrpcHandler](Handlers-GrpcHandler) — conversion at the protocol boundary
- [Storage-StorageEngine](Storage-StorageEngine) — storing `BinaryValue` in MVCC versions
- [Design-Binary-Values](Design-Binary-Values) — detailed rationale for the type choice
