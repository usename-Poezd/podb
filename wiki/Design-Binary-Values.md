# Design-Binary-Values — Binary value design

> This document records the architectural decisions for supporting binary values in `podb` without changing the `std::unordered_map` index.

## Final choice

```
key   = std::string                    (string-based, unchanged)
value = std::vector<std::byte>         (explicit binary type)
index = std::unordered_map             (unchanged for now)
wire  = protobuf bytes                 (binary wire format)
```

## Why `std::string` is unsuitable for values

Although `std::string` can technically store `\0` and arbitrary bytes, it causes problems in the codebase:

### Semantic problem

`std::string value` looks like text. Developers inevitably start writing:

```cpp
value.c_str()
printf("%s", value.c_str())
```

This is the wrong mental model for a binary payload.

### Logging problem

Logging `value.c_str()` for binary values:
- is semantically incorrect;
- truncates output at the first `\0`;
- disrupts the terminal with garbage bytes.

### Domain model problem

```
"it is bytes on the wire and a string internally, but treat it as bytes"
```

A hidden rule instead of an explicit type. An undesirable compromise.

## Why keys remain strings

Routing is based on `std::hash<std::string>{}(key) % num_cores`. Changing the key type would affect:
- router hashing semantics;
- protobuf schema;
- the client API;
- compatibility.

The task concerns **values**, not the key space. A minimal diff and zero architectural risk.

## Type choice: `std::vector<std::byte>`

```cpp
using BinaryValue = std::vector<std::byte>;
```

**Advantages:**
- binary semantics are obvious at the type level;
- contiguous storage;
- a standard container with full STL support;
- compatible with future arena/blob-handle redesigns;
- requires no complex ownership system.

### Why not a custom container

A custom wrapper, blob handle, arena-backed storage, or small-buffer optimization may be needed later. For now, that would be premature complexity. The goal of this stage is **type safety**, not a storage redesign.

## Protobuf / wire boundary

Protobuf `bytes` is still represented as `std::string` in generated C++ — this is a **transport detail**, not the domain model:

```
protobuf/generated layer → std::string (transport)
domain model → BinaryValue (explicit binary type)
```

### Conversion — only at the boundary

```cpp
// src/handlers/proto_convert.h
inline BinaryValue FromProtoBytes(const std::string& bytes);
inline std::string ToProtoBytes(const BinaryValue& value);
```

Conversion must not be scattered across StorageEngine, KvExecutor, Task, and Router. It belongs **only** in GrpcHandler / the protocol boundary.

## Hot path: minimizing copies

### Write path

```
protobuf request bytes
  → GrpcHandler: convert once → BinaryValue
  → move into Task
  → move into StorageEngine
```

### Read path

```
StorageEngine returns BinaryValue
  → move into response Task
  → GrpcHandler: serialize once → protobuf bytes
```

Focus: **minimize copies, not obsess over the container name.** The main risks are unnecessary temporary objects and repeated conversions, not the container type itself.

## Logging rules

For binary values:
- log the **size**, not the contents;
- optionally: a hex preview of the first N bytes;
- **never** print a raw string.

```
SET key="blob:1" size=128
GET key="blob:1" found=yes size=128
```

## Invariants

1. **BinaryValue is opaque** — no code outside the protocol layer interprets a value as UTF-8 / a C-string;
2. **BinaryValue may contain any byte sequence**, including `0x00`;
3. **Logging must not print value as text** by default;
4. **Key routing remains string-based** and unchanged;
5. **Wire format uses protobuf `bytes`** for value fields.

## Why `std::unordered_map` stays

The current task is to explicitly support binary values without redesigning the storage engine:
- retain the current code simplicity;
- a minimal diff;
- clear Get/Set behavior;
- no need to design an arena/blob-handle/index redesign now.

### What we deliberately do not implement

- flat hash map;
- custom allocator for long-lived blobs;
- segmented blob arena;
- inline-small-value optimization;
- zero-copy binary handles;
- small-vector / rope / chunked value storage.

All of this belongs to a different stage of optimization.

## Limitations of the approach

### What it provides
- clean typing;
- explicit binary semantics;
- minimal architectural risk;
- good compatibility with the current code.

### What it does not solve
- zero-alloc hot path;
- arena-backed storage;
- cheap MVCC version sharing;
- minimizing allocations for large blobs.

This is a **correct and clean baseline**, not the final high-performance blob architecture.

## Compatibility with MVCC / WAL

The chosen type is compatible with the transaction model:

```cpp
struct VersionedValue {
  uint64_t commit_ts;
  BinaryValue value;
  uint64_t tx_id;
  bool is_intent;
  bool is_deleted;
};
```

WAL serializes binary payloads as raw bytes + length. Checkpoint serialization was designed for arbitrary bytes from the start.

## Risks and mitigations

| Risk | Mitigation |
|------|-----------|
| More allocations than with string (no SSO) | A deliberate cost for an explicit model; optimize later based on profiling |
| Conversions scattered across the code | Keep conversion strictly in protocol boundary helpers |
| Loss of observability without payload logs | Log size and a controlled hex preview |

## Final formula

```
Before: unordered_map<string, string>  — text-biased
Now:    unordered_map<string, BinaryValue>  — binary-first
Future: flat index + blob handles + arena — production-grade

Principle: correct binary semantics first, performance redesign later if needed
```

## See also

- [Core-Types](Core-Types) — `BinaryValue` definition
- [Handlers-GrpcHandler](Handlers-GrpcHandler) — protocol boundary (conversion)
- [Storage-StorageEngine](Storage-StorageEngine) — storing `BinaryValue` in MVCC versions
