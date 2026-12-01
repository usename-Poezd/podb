# Router — Key-based routing

## What it is

`Router` (`src/router/router.h`, `src/router/router.cpp`) is the key ownership decision layer. It determines which core should execute an operation and delivers the task there.

## Why it is needed

In the thread-per-core model, each key belongs to exactly one core:

```
owner = std::hash<std::string>{}(key) % num_cores
```

Router is separate from Executor and Transport so that:
- key ownership logic is simple and deterministic;
- routing is not mixed with execution;
- all cores independently compute the same rule without coordination.

## How it works

### Routing algorithm

```mermaid
flowchart TD
    START["RouteTask(task)"] --> TYPE{"Task type?"}
    TYPE -->|GC_REQUEST| LOCAL["Execute locally<br/>(GC is always per-core)"]
    TYPE -->|TX_FINALIZE / TX_PREPARE| LOCAL_DIRECT["Execute locally<br/>(direct-to-core)"]
    TYPE -->|"GET/SET/TX_EXECUTE"| HASH["target = hash(key) % num_cores"]
    HASH --> COMPARE{"target ==<br/>local_core_id?"}
    COMPARE -->|Yes| EXEC_LOCAL["local_execute_(task)<br/>→ KvExecutor::Execute()"]
    COMPARE -->|No| PUSH_REMOTE["workers_[target]->PushTask(task)<br/>→ transport through eventfd"]
```

### Special cases

| Task type | Behavior | Reason |
|------------|-----------|---------|
| `GC_REQUEST` | Always local | GC is a per-core operation |
| `TX_PREPARE_REQUEST` | Always local | Sent directly to the participant core |
| `TX_FINALIZE_COMMIT/ABORT_REQUEST` | Always local | Sent directly to the participant core |
| `GET/SET_REQUEST` | By hash(key) | Standard routing |
| `TX_EXECUTE_GET/SET_REQUEST` | By hash(key) | Standard routing |

### SendToCore — direct addressing

```cpp
void SendToCore(int target_core, Task task);
```

Used by `TxCoordinator` to send `TX_PREPARE` and `TX_FINALIZE` to specific participant cores, bypassing key-based routing.

`RouteTask`/`SendToCore` log each routing action (`ROUT ... → Core N`, `SEND local FIN tx=...`) through
`PODB_VLOG(...)` (`src/core/verbose_log.h`) — disabled by default, enabled by the `--verbose` flag of `db_engine`
(see [Build-Deploy § Logging](Build-Deploy#logging---verbose)).

## Public API

```cpp
class Router {
public:
    Router(int local_core_id,
           std::vector<Worker*> all_workers,
           std::function<void(Task)> local_execute);
    // local_core_id: ID of the current core
    // all_workers: pointers to all Workers (by index = core_id)
    // local_execute: callback for local execution (KvExecutor::Execute)

    [[nodiscard]] int RouteKey(const std::string& key) const noexcept;
    // Returns the owner core: hash(key) % num_cores

    void RouteTask(Task task);
    // Routes the task: locally or to a remote core.

    void SendToCore(int target_core, Task task);
    // Sends the task to a specific core (for 2PC finalize/prepare).
};
```

### Routing invariants

1. **Determinism**: the same key is always routed to the same core;
2. **Uniformity**: `std::hash` distributes keys uniformly;
3. **Independence**: all cores compute ownership independently, without coordination;
4. **Immutability**: the routing rule does not change during operation;
5. **Single owner**: each key belongs to exactly one core.

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Core-CoreDispatcher](Core-CoreDispatcher) | Calls `RouteTask()` for request tasks on Core 0 |
| [Core-Worker](Core-Worker) | `PushTask()` to send to a remote core; task_processor = `RouteTask()` on worker cores |
| [Execution-KvExecutor](Execution-KvExecutor) | The `local_execute` callback executes the task through KvExecutor |
| [Transaction-TxCoordinator](Transaction-TxCoordinator) | Calls `RouteTask()` for TX_EXECUTE, `SendToCore()` for PREPARE/FINALIZE |

## See also

- [Core-Worker](Core-Worker) — transport between cores (ConcurrentQueue + eventfd)
- [Execution-KvExecutor](Execution-KvExecutor) — local task execution on the owner core
- [Request-Flow](Request-Flow) — the full request path through Router
- [Recovery](Recovery) — repartitioning when `num_cores` changes
