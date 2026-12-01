# Handlers-GrpcHandler — gRPC handler

## What it is

`GrpcHandler` (`src/handlers/grpc_handler.h`) is the external protocol entry point. It translates gRPC calls into the internal `Task` model and back, using a coroutine-based async model.

`ProtoConvert` (`src/handlers/proto_convert.h`) provides inline converters between protobuf `bytes` and `BinaryValue`.

## Why it is needed

gRPC specifics (protobuf messages, completion queues, async streams) should not leak into routing, storage, and inter-core transport. `GrpcHandler` isolates the entire protocol layer in one place:

- accepts 7 RPC types;
- constructs a `Task` from protobuf;
- waits for a response through a coroutine;
- converts the response back to protobuf.

## How it works

### Coroutine lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant GH as GrpcHandler
    participant RT as RequestTracker
    participant CD as CoreDispatcher
    participant OC as Owner Core

    C->>GH: gRPC Get/Set/Execute/...
    GH->>GH: Create request Task
    GH->>RT: AllocSlot() → request_id
    GH->>RT: SetCompletion(index, handler)
    GH->>CD: dispatch_fn_(task)
    Note over GH: co_await — coroutine suspended

    CD->>OC: Routing → execution
    OC-->>CD: Response task
    CD->>GH: ResumeCoroutine(request_id, response)
    GH->>RT: Fulfill(request_id, response)
    Note over GH: Completion handler → coroutine resumed

    GH->>GH: Convert response → protobuf
    GH-->>C: rpc.finish(response)
```

### The `async_initiate` pattern

The key mechanism is a bridge between callback-based `RequestTracker` and coroutine-based `awaitable`:

```cpp
boost::asio::awaitable<Task> WaitForResponse(Task task) {
    co_return co_await boost::asio::async_initiate<
        const boost::asio::use_awaitable_t<...>, void(Task)>(
        [this, task = std::move(task)](auto&& handler) mutable {
            auto shared = std::make_shared<Handler>(std::move(handler));
            uint64_t rid = tracker_.AllocSlot();
            uint32_t index = static_cast<uint32_t>(rid & 0xFFFFFFFF);
            task.request_id = rid;
            task.reply_to_core = core_id_;
            tracker_.SetCompletion(index, [this, index, shared]() {
                auto resp = tracker_.GetResponse(index);
                (*shared)(std::move(resp));
            });
            dispatch_fn_(std::move(task));
        },
        boost::asio::use_awaitable);
}
```

1. `async_initiate` creates a completion handler;
2. The handler is wrapped in `shared_ptr` to extend its lifetime;
3. A `request_id` is allocated, the task is sent through `dispatch_fn_`;
4. The coroutine is suspended at `co_await`;
5. When the response arrives → `Fulfill()` → handler called → coroutine resumes.

### 7 RPC handlers

| RPC | Handler | Task Type |
|-----|---------|-----------|
| `Get` | `HandleGet` | `GET_REQUEST` → `GET_RESPONSE` |
| `Set` | `HandleSet` | `SET_REQUEST` → `SET_RESPONSE` |
| `BeginTransaction` | `HandleBeginTransaction` | `TX_BEGIN_REQUEST` → `TX_BEGIN_RESPONSE` |
| `Execute` | `HandleExecute` | `TX_EXECUTE_GET/SET_REQUEST` → `TX_EXECUTE_RESPONSE` |
| `Commit` | `HandleCommit` | `TX_COMMIT_REQUEST` → `TX_COMMIT_RESPONSE` |
| `Rollback` | `HandleRollback` | `TX_ROLLBACK_REQUEST` → `TX_ROLLBACK_RESPONSE` |
| `Heartbeat` | `HandleHeartbeat` | `TX_HEARTBEAT_REQUEST` → `TX_HEARTBEAT_RESPONSE` |

All handlers are registered through `agrpc::register_awaitable_rpc_handler` with `boost::asio::detached`.

Each handler logs the request/response (`>>> GET "key"`, `<<< SET ok=yes`, ...) through `PODB_VLOG(...)`
(`src/core/verbose_log.h`) — disabled by default, enabled by the `--verbose` flag of `db_engine`. This is not free
debug printing: `perf` profiling showed that unconditional `printf` on every RPC consumed ~3% CPU
of the ingress thread (Core 0), hence runtime gating rather than simple removal — tracing is sometimes needed, but should not
cost everyone else throughput. For details, see [Build-Deploy § Logging](Build-Deploy#logging---verbose).

### ProtoConvert — protocol boundary

```cpp
inline BinaryValue FromProtoBytes(const std::string& bytes);
// Reinterpret protobuf string as BinaryValue
// Used on input: req.value() → BinaryValue

inline std::string ToProtoBytes(const BinaryValue& value);
// Reinterpret BinaryValue as protobuf string
// Used on output: response.value → set_value()
```

Conversion happens **only** in `GrpcHandler` — neither `StorageEngine`, `KvExecutor`, nor `Router` knows about protobuf.

## Public API

```cpp
class GrpcHandler {
public:
    GrpcHandler(int core_id, std::function<void(Task)> dispatch_fn);
    // core_id: always 0 (ingress core)
    // dispatch_fn: callback for sending Task to CoreDispatcher

    db::Database::AsyncService& GetService();
    // Returns the gRPC AsyncService for registration on the server

    void RegisterHandlers(agrpc::GrpcContext& grpc_ctx);
    // Registers all 7 RPC handlers

    void ResumeCoroutine(uint64_t request_id, Task response);
    // Called by CoreDispatcher when a response task arrives
    // Delegates to tracker_.Fulfill()

private:
    RequestTracker tracker_;  // 65536 slots
};
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Async-RequestTracker](Async-RequestTracker) | Owns `RequestTracker` for request/response correlation |
| [Core-CoreDispatcher](Core-CoreDispatcher) | Calls `ResumeCoroutine()` when a response arrives |
| [Core-Worker](Core-Worker) | Registered through `RegisterGrpcService()`, handlers through `AddStartupTask()` |
| [Core-Types](Core-Types) | `FromProtoBytes`/`ToProtoBytes` convert to `BinaryValue` |

## See also

- [gRPC-API](gRPC-API) — complete API reference (all RPCs and messages)
- [Async-RequestTracker](Async-RequestTracker) — request/response correlation
- [Core-CoreDispatcher](Core-CoreDispatcher) — routing responses to GrpcHandler
- [Request-Flow](Request-Flow) — the full request path through GrpcHandler
