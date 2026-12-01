# Core-CoreDispatcher — Central dispatcher on Core 0

## What it is

`CoreDispatcher` (`src/core/core_dispatcher.h`) is the central branching point on the ingress core (Core 0). It routes incoming tasks to the appropriate handler by type: requests → Router, responses → GrpcHandler, tx control → TxCoordinator.

## Why it is needed

Two flows converge on Core 0:
- **New requests** from GrpcHandler → must be routed through Router;
- **Responses** from worker cores → must be returned to GrpcHandler;
- **TX control** — Begin/Commit/Rollback/Heartbeat → TxCoordinator;
- **2PC responses** — Prepare/Finalize responses → TxCoordinator.

Without CoreDispatcher, this branching logic would be scattered across `main.cpp`, `Worker`, and handler code.

## How it works

### Dispatch (6 branches)

```mermaid
flowchart TD
    START["Dispatch(task)"] --> CHK1{"TX_PREPARE<br/>_RESPONSE?"}
    CHK1 -->|Yes| TC_PREP["TxCoordinator<br/>.HandlePrepareResponse()"]
    CHK1 -->|No| CHK2{"TX_FINALIZE<br/>_RESPONSE?"}
    CHK2 -->|Yes| TC_FIN["TxCoordinator<br/>.HandleFinalizeResponse()"]
    CHK2 -->|No| CHK3{"Any<br/>Response?"}
    CHK3 -->|Yes| GH["GrpcHandler<br/>.ResumeCoroutine(rid, resp)"]
    CHK3 -->|No| CHK4{"TX Control?<br/>(BEGIN/COMMIT/<br/>ROLLBACK/HB)"}
    CHK4 -->|Yes| TC_CTRL["TxCoordinator<br/>.HandleControl()"]
    CHK4 -->|No| CHK5{"TX Execute?<br/>(EXEC_GET/<br/>EXEC_SET)"}
    CHK5 -->|Yes| TC_EXEC["TxCoordinator<br/>.HandleExecute()"]
    CHK5 -->|No| ROUTER["Router<br/>.RouteTask()"]
```

### Check priority

1. **TX_PREPARE_RESPONSE** → TxCoordinator (2PC voting);
2. **TX_FINALIZE_*_RESPONSE** → TxCoordinator (2PC finalization);
3. **Any *_RESPONSE** → GrpcHandler (coroutine resumption);
4. **TX Control** → TxCoordinator (transaction management);
5. **TX Execute** → TxCoordinator (routing through the coordinator);
6. **Default (GET/SET)** → Router (standard routing).

Responses are checked **before** requests — waiting RPCs should be resumed as quickly as possible.

## Public API

```cpp
class CoreDispatcher {
public:
    CoreDispatcher(Router& router,
                   GrpcHandler& handler,
                   TxCoordinator& tx_coordinator);

    void Dispatch(Task task);
    // Routes the task to the appropriate handler by type.
};
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Core-Worker](Core-Worker) | `task_processor` on Core 0 = `dispatcher.Dispatch` |
| [Router](Router) | Receives non-tx request tasks |
| [Handlers-GrpcHandler](Handlers-GrpcHandler) | Receives response tasks to resume coroutines |
| [Transaction-TxCoordinator](Transaction-TxCoordinator) | Receives TX control, execute, prepare/finalize responses |

## See also

- [Architecture-Overview](Architecture-Overview) — the role of CoreDispatcher in the overall architecture
- [Request-Flow](Request-Flow) — the task path through CoreDispatcher
- [Transaction-Flow](Transaction-Flow) — TX tasks through CoreDispatcher
