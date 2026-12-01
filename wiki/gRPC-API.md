# gRPC API — API reference

## Overview

The `proto/service.proto` file defines a single gRPC service, `Database`, with 7 RPC methods and 14 message types. This is the complete external API surface of `podb`.

## The `Database` service

```protobuf
service Database {
    rpc Set (SetRequest) returns (SetResponse);
    rpc Get (GetRequest) returns (GetResponse);
    rpc BeginTransaction (BeginTxRequest) returns (BeginTxResponse);
    rpc Execute (ExecuteRequest) returns (ExecuteResponse);
    rpc Commit (CommitRequest) returns (CommitResponse);
    rpc Rollback (RollbackRequest) returns (RollbackResponse);
    rpc Heartbeat (HeartbeatRequest) returns (HeartbeatResponse);
}
```

## Non-transactional operations

### `Set` — Write a key

Unconditionally writes a value for a key. Does not require a transaction.

**Request:**

| Field | Type | Description |
|------|-----|----------|
| `key` | `string` | Key (non-empty string) |
| `value` | `bytes` | Value (arbitrary binary data, may be empty) |

**Response:**

| Field | Type | Description |
|------|-----|----------|
| `success` | `bool` | `true` — the write succeeded |
| `error_message` | `string` | Error details (only if `success = false`) |

**Semantics:**
- Unconditional write (no CAS, no API-level versioning);
- Waits for a response after execution on the owner core;
- Writing to WAL ensures durability;
- Non-transactional — immediately visible to other clients.

---

### `Get` — Read a key

Point lookup of the latest committed version.

**Request:**

| Field | Type | Description |
|------|-----|----------|
| `key` | `string` | Key to read |

**Response:**

| Field | Type | Description |
|------|-----|----------|
| `found` | `bool` | `true` — the key exists |
| `value` | `bytes` | Value (empty if `found = false`) |

**Semantics:**
- Reads at the current point in time (point-in-time);
- Returns the latest committed version;
- Non-transactional — without snapshot isolation;
- Fast path: does not write to WAL (read-only).

---

## Transactional operations

### `BeginTransaction` — Start a transaction

Creates a new transaction with an assigned snapshot timestamp.

**Request:**

| Field | Type | Description |
|------|-----|----------|
| `isolation_level` | `string` | `"SNAPSHOT"` (default). In the future: `"SERIALIZABLE"` |
| `priority` | `uint32` | Optional. `0` (default) → the server assigns `NORMAL` (500). Affects **only** retry-backoff on write-write conflicts (see below) — does not grant the right to displace another transaction's intent |

**Response:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Unique transaction ID |
| `snapshot_ts` | `uint64` | Snapshot timestamp for Snapshot Isolation |
| `success` | `bool` | `true` — the transaction has started |
| `error` | `string` | Error details (if `success = false`) |
| `priority` | `uint32` | The actual assigned transaction priority (echo of an explicit value or the assigned default) |

**Semantics:**
- Snapshot Isolation: all reads within the transaction see a consistent snapshot at `snapshot_ts`;
- The coordinator (Core 0) assigns `tx_id`, `snapshot_ts`, and `priority`;
- `priority` is bound to `tx_id` for the transaction's entire lifecycle — it persists across repeated `Execute` calls, but not across a new `Begin()` (restarting the transaction from scratch resets it to the default unless explicitly provided);
- A transaction lives for 30 seconds without a heartbeat (lease timeout);
- `Heartbeat` extends the lease.

---

### `Execute` — Execute an operation within a transaction

Executes GET or SET in the context of an active transaction.

**Request:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Transaction ID (from `BeginTransaction`) |
| `operation` | `string` | `"GET"` or `"SET"` |
| `key` | `string` | Key |
| `value` | `bytes` | Value (only for SET, empty for GET) |

**Response:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Echo transaction ID |
| `found` | `bool` | For GET: whether the key was found |
| `value` | `bytes` | For GET: the value |
| `success` | `bool` | `true` — the operation succeeded |
| `error` | `string` | Error details (if `success = false`) |
| `retry_after_ms` | `uint32` | Only when `error = "write_write_conflict"`, otherwise `0`. A backoff hint for retries (see below) |

**Semantics:**
- **GET**: reads from the snapshot at `snapshot_ts`, sees its own write intents (read-your-own-writes);
- **SET**: creates a write intent (not yet committed);
- Multiple Execute calls accumulate write intents;
- A write-write conflict is detected immediately (if another transaction already has an intent on the same key) → `success = false`, `error = "write_write_conflict"`, no-wait — the conflict is resolved by arrival order, not by transaction priority/age;
- `retry_after_ms` is exponential backoff with jitter, increasing with this transaction's number of consecutive conflicts and scaled inversely to its `priority` (higher priority → shorter backoff → a better chance of getting ahead of short-lived competitors). This is a hint, not a guarantee — the server does not block anything, and the client may ignore it. For details and limitations of the mechanism, see [[Design-MVCC-Transactions]], the “Priority + retry-backoff” section.

---

### `Commit` — Commit a transaction

Initiates the 2PC protocol to atomically commit all write intents.

**Request:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Transaction ID |

**Response:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Echo transaction ID |
| `success` | `bool` | `true` — commit succeeded |
| `error` | `string` | Abort reason (if `success = false`) |

**Semantics:**
- Two-Phase Commit (2PC):
  1. **Prepare** — the coordinator sends `TX_PREPARE_REQUEST` to all participant cores;
  2. **Validation** — each core validates its write intents (OCC);
  3. **Vote** — YES (can commit) or NO (conflict);
  4. **Finalize** — if all vote YES → `TX_FINALIZE_COMMIT_REQUEST`; if at least one votes NO → `TX_FINALIZE_ABORT_REQUEST`;
- Atomicity: all or nothing across all cores;
- Durability: the commit decision is written to WAL before the response.

---

### `Rollback` — Roll back a transaction

Immediately rolls back all write intents.

**Request:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Transaction ID |

**Response:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Echo transaction ID |
| `success` | `bool` | `true` — rollback completed |

**Semantics:**
- Immediate abort: all write intents are removed;
- Idempotent: repeating rollback for a nonexistent transaction succeeds.

---

### `Heartbeat` — Extend the lease

Extends the lifetime of an active transaction.

**Request:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Transaction ID |

**Response:**

| Field | Type | Description |
|------|-----|----------|
| `tx_id` | `uint64` | Echo transaction ID |
| `alive` | `bool` | `true` — the transaction is still active; `false` — already expired/aborted |

**Semantics:**
- Extends the lease by 30 seconds;
- Without a heartbeat, the reaper on Core 0 automatically aborts the transaction after the timeout;
- Useful for long-running client operations.

---

## Usage example (pseudocode)

```python
# Simple operations
db.Set(key="user:1", value=b"Alice")
resp = db.Get(key="user:1")
# resp.found = true, resp.value = b"Alice"

# Transactional transfer
tx = db.BeginTransaction(isolation_level="SNAPSHOT")
# tx.tx_id = 42, tx.snapshot_ts = 1000

a = db.Execute(tx_id=42, operation="GET", key="account:A")
b = db.Execute(tx_id=42, operation="GET", key="account:B")

db.Execute(tx_id=42, operation="SET", key="account:A", value=encode(decode(a.value) - 100))
db.Execute(tx_id=42, operation="SET", key="account:B", value=encode(decode(b.value) + 100))

result = db.Commit(tx_id=42)
if not result.success:
    # Conflict → retry with a new transaction
    db.Rollback(tx_id=42)
```

## Error handling

| Situation | RPC | Behavior |
|----------|-----|-----------|
| Key not found | Get | `found = false`, `success = true` (not an error) |
| Write-write conflict | Execute (SET) | `success = false`, `error = "write_write_conflict"`, `retry_after_ms > 0` |
| Transaction not found | Execute/Commit/Rollback | `success = false`, `error = "tx_not_found"` |
| Transaction not active | Execute/Commit | `success = false`, `error = "tx_not_active"` |
| OCC conflict during prepare | Commit | `success = false`, `error` contains the reason |
| Lease expired | Heartbeat | `alive = false` |

## Protobuf types

All value fields use `bytes` (not `string`), which means:
- arbitrary binary data;
- may contain `\0`;
- represented as `std::string` by C++ protobuf, but converted to `BinaryValue` at the protocol boundary.

## See also

- [Handlers-GrpcHandler](Handlers-GrpcHandler) — server-side RPC handling
- [Transaction-Flow](Transaction-Flow) — complete transaction flow through 2PC
- [Request-Flow](Request-Flow) — complete non-transactional request flow
- [Core-Types](Core-Types) — the `BinaryValue` type for values
