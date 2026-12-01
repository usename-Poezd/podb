# Core-Task — Internal message envelope

## What it is

`Task` (`src/core/task.h`) is a universal internal message format that passes through all layers of the system. Every request, response, transaction command, and maintenance operation is represented as a `Task`.

## Why it is needed

In a thread-per-core architecture, a request passes through many components: GrpcHandler → CoreDispatcher → Router → Worker transport → KvExecutor → StorageEngine and back. A unified message format enables:

- **all layers to speak the same language** — no need to convert between different types;
- **routing by `type`** — CoreDispatcher, Router, and KvExecutor use `TaskType` for dispatch;
- **request/response correlation** — through the `request_id` field;
- **response addressing** — through the `reply_to_core` field.

## How it works

### Enum `TaskType`

All task types are organized into three groups:

```mermaid
graph TD
    subgraph "Basic operations"
        GET_REQ[GET_REQUEST]
        SET_REQ[SET_REQUEST]
        GET_RESP[GET_RESPONSE]
        SET_RESP[SET_RESPONSE]
    end

    subgraph "Transaction control"
        TX_BEGIN_REQ[TX_BEGIN_REQUEST]
        TX_COMMIT_REQ[TX_COMMIT_REQUEST]
        TX_ROLLBACK_REQ[TX_ROLLBACK_REQUEST]
        TX_HEARTBEAT_REQ[TX_HEARTBEAT_REQUEST]
        TX_BEGIN_RESP[TX_BEGIN_RESPONSE]
        TX_COMMIT_RESP[TX_COMMIT_RESPONSE]
        TX_ROLLBACK_RESP[TX_ROLLBACK_RESPONSE]
        TX_HEARTBEAT_RESP[TX_HEARTBEAT_RESPONSE]
    end

    subgraph "Transaction execution and 2PC"
        TX_EXEC_GET[TX_EXECUTE_GET_REQUEST]
        TX_EXEC_SET[TX_EXECUTE_SET_REQUEST]
        TX_EXEC_RESP[TX_EXECUTE_RESPONSE]
        TX_PREP_REQ[TX_PREPARE_REQUEST]
        TX_PREP_RESP[TX_PREPARE_RESPONSE]
        TX_FIN_COMMIT_REQ[TX_FINALIZE_COMMIT_REQUEST]
        TX_FIN_ABORT_REQ[TX_FINALIZE_ABORT_REQUEST]
        TX_FIN_COMMIT_RESP[TX_FINALIZE_COMMIT_RESPONSE]
        TX_FIN_ABORT_RESP[TX_FINALIZE_ABORT_RESPONSE]
    end

    subgraph "Maintenance"
        GC_REQ[GC_REQUEST]
        GC_RESP[GC_RESPONSE]
    end
```

### Complete `TaskType` table

| Type | Category | Direction | Handler |
|-----|-----------|-------------|------------|
| `GET_REQUEST` | Basic | Request | Router → KvExecutor |
| `SET_REQUEST` | Basic | Request | Router → KvExecutor |
| `GET_RESPONSE` | Basic | Response | CoreDispatcher → GrpcHandler |
| `SET_RESPONSE` | Basic | Response | CoreDispatcher → GrpcHandler |
| `TX_BEGIN_REQUEST` | Tx Control | Request | TxCoordinator |
| `TX_COMMIT_REQUEST` | Tx Control | Request | TxCoordinator |
| `TX_ROLLBACK_REQUEST` | Tx Control | Request | TxCoordinator |
| `TX_HEARTBEAT_REQUEST` | Tx Control | Request | TxCoordinator |
| `TX_BEGIN_RESPONSE` | Tx Control | Response | CoreDispatcher → GrpcHandler |
| `TX_COMMIT_RESPONSE` | Tx Control | Response | CoreDispatcher → GrpcHandler |
| `TX_ROLLBACK_RESPONSE` | Tx Control | Response | CoreDispatcher → GrpcHandler |
| `TX_HEARTBEAT_RESPONSE` | Tx Control | Response | CoreDispatcher → GrpcHandler |
| `TX_EXECUTE_GET_REQUEST` | Tx Execute | Request | TxCoordinator → Router → KvExecutor |
| `TX_EXECUTE_SET_REQUEST` | Tx Execute | Request | TxCoordinator → Router → KvExecutor |
| `TX_EXECUTE_RESPONSE` | Tx Execute | Response | TxCoordinator → GrpcHandler |
| `TX_PREPARE_REQUEST` | 2PC | Request | Router → KvExecutor (direct-to-core) |
| `TX_PREPARE_RESPONSE` | 2PC | Response | CoreDispatcher → TxCoordinator |
| `TX_FINALIZE_COMMIT_REQUEST` | 2PC | Request | Router → KvExecutor (direct-to-core) |
| `TX_FINALIZE_ABORT_REQUEST` | 2PC | Request | Router → KvExecutor (direct-to-core) |
| `TX_FINALIZE_COMMIT_RESPONSE` | 2PC | Response | CoreDispatcher → TxCoordinator |
| `TX_FINALIZE_ABORT_RESPONSE` | 2PC | Response | CoreDispatcher → TxCoordinator |
| `GC_REQUEST` | Maintenance | Request | Router → KvExecutor (always local) |
| `GC_RESPONSE` | Maintenance | Response | (not handled) |

### `Task` structure

```cpp
struct Task {
    // --- Operation type ---
    TaskType type = TaskType::GET_REQUEST;

    // --- Request payload ---
    std::string key;          // Key for GET/SET (routing by hash(key))
    BinaryValue value;        // Value for SET (binary data)

    // --- Response payload ---
    bool found = false;       // GET: whether the key was found
    bool success = true;      // Whether the operation succeeded

    // --- Routing and correlation ---
    uint64_t request_id = 0;  // ID for request ↔ response correlation
    int reply_to_core = -1;   // Where to send the response (always Core 0 for external RPCs)

    // --- Transaction fields ---
    uint64_t tx_id = 0;       // Transaction ID (0 = no transaction)
    uint64_t snapshot_ts = 0; // Snapshot timestamp for Snapshot Isolation
    uint64_t commit_ts = 0;   // Commit timestamp for finalize operations

    // --- Errors ---
    std::string error_message; // Error details (empty = no error)

    // --- Priority / retry-backoff (write-write conflicts) ---
    uint32_t priority = 0;       // In a Begin request: 0 = unspecified (coordinator assigns default).
                                  // In an Execute request on the owner core: priority of the tx owner.
    uint32_t retry_after_ms = 0; // Backoff hint on write_write_conflict, otherwise 0.
};
```

### Helper methods

```cpp
bool IsRequest() const noexcept;      // true for all *_REQUEST types
bool IsResponse() const noexcept;     // true for all *_RESPONSE types
bool IsTxControl() const noexcept;    // BEGIN/COMMIT/ROLLBACK/HEARTBEAT — handled by TxCoordinator
bool IsTxExecute() const noexcept;    // TX_EXECUTE_GET/SET/RESPONSE — routed through TxCoordinator
bool IsTxFinalize() const noexcept;   // TX_FINALIZE_COMMIT/ABORT_REQUEST — direct-to-core
bool IsTxPrepare() const noexcept;    // TX_PREPARE_REQUEST — direct-to-core
bool IsTxPrepareResponse() const noexcept;    // TX_PREPARE_RESPONSE
bool IsTxFinalizeResponse() const noexcept;   // TX_FINALIZE_*_RESPONSE
const char* OpName() const noexcept;  // Human-readable name ("GET", "SET", "BEGIN", ...)
```

### `TaskTypeName` function

```cpp
const char* TaskTypeName(TaskType t) noexcept;
// Returns a 4-character name for logging: "GET ", "SET←", "TXBG", etc.
```

## Public API

The full API is described above in the "Task structure" and "Helper methods" sections.

Key fields for each scenario:

| Scenario | Key fields |
|----------|---------------|
| Non-tx GET | `type`, `key`, `request_id`, `reply_to_core` |
| Non-tx SET | `type`, `key`, `value`, `request_id`, `reply_to_core` |
| Tx Execute | `type`, `key`, `value`, `tx_id`, `snapshot_ts`, `priority`, `request_id`, `reply_to_core` (+`retry_after_ms` in the response on conflict) |
| Tx Prepare | `type`, `tx_id`, `reply_to_core` |
| Tx Finalize | `type`, `tx_id`, `commit_ts`, `reply_to_core` |
| GC | `type`, `snapshot_ts` (used as a watermark) |

## Relationships with other modules

`Task` is the central type used by **all** modules:

| Module | How it uses Task |
|--------|-------------------|
| [Handlers-GrpcHandler](Handlers-GrpcHandler) | Creates a request Task from protobuf, receives a response Task |
| [Async-RequestTracker](Async-RequestTracker) | Stores pending Task responses, indexes by request_id |
| [Core-CoreDispatcher](Core-CoreDispatcher) | Routes Task by type (request/response/tx) |
| [Router](Router) | Computes the owner core from `task.key` |
| [Core-Worker](Core-Worker) | Transports Task between cores through ConcurrentQueue |
| [Execution-KvExecutor](Execution-KvExecutor) | Dispatch by `task.type`, execution on the owner core |
| [Transaction-TxCoordinator](Transaction-TxCoordinator) | Handling TX_* types, 2PC coordination |

## See also

- [Core-Types](Core-Types) — definition of `BinaryValue`, used in `Task::value`
- [Core-CoreDispatcher](Core-CoreDispatcher) — routing Task by type on Core 0
- [Execution-KvExecutor](Execution-KvExecutor) — dispatch and execution of Task on the owner core
- [Architecture-Overview](Architecture-Overview) — overall architecture and message flow
