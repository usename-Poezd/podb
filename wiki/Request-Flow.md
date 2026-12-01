# Request-Flow — Request Flow

## What It Is

The complete end-to-end flow of non-transactional `Get` and `Set` requests through all system layers.

## Sequence diagram

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GH as GrpcHandler
    participant RT as RequestTracker
    participant CD as CoreDispatcher
    participant R0 as Router (Core 0)
    participant T as Transport<br/>(PushTask + eventfd)
    participant RN as Router (Owner Core)
    participant KV as KvExecutor
    participant SE as StorageEngine

    C->>GH: gRPC Get/Set
    GH->>RT: AllocSlot() → request_id
    GH->>RT: SetCompletion(index, handler)
    GH->>CD: dispatch_fn_(request task)
    Note over GH: co_await (suspended)

    CD->>R0: RouteTask(task)
    R0->>R0: owner = hash(key) % num_cores

    alt Owner == Core 0 (local)
        R0->>KV: local_execute(task)
    else Owner == Core N (remote)
        R0->>T: workers_[N]->PushTask(task)
        T->>RN: eventfd wake → dequeue
        RN->>KV: local_execute(task)
    end

    KV->>SE: Get(key) or Set(key, value)
    SE-->>KV: result
    KV->>KV: Build response task
    KV->>T: workers_[0]->PushTask(response)

    T->>CD: eventfd wake → dequeue → Dispatch(response)
    CD->>GH: ResumeCoroutine(request_id, response)
    GH->>RT: Fulfill(request_id, response)
    Note over GH: Coroutine resumed

    GH->>GH: Convert to protobuf
    GH-->>C: rpc.finish(response)
```

## Step-by-Step Description

### Step 1: Client Sends a Request

The client connects to the sole gRPC ingress on **Core 0** and calls `Get` or `Set`.

### Step 2: GrpcHandler Creates a Task

[GrpcHandler](Handlers-GrpcHandler) converts the protobuf request into an internal [Task](Core-Task):
- `task.type = GET_REQUEST` or `SET_REQUEST`
- `task.key = req.key()`
- `task.value = FromProtoBytes(req.value())` (only for Set)

### Step 3: RequestTracker Allocates a Correlation Slot

[RequestTracker](Async-RequestTracker), through [SlabAllocator](Core-SlabAllocator):
- issues `request_id = (generation << 32) | index`
- saves the completion handler
- sets `task.reply_to_core = 0`

### Step 4: Coroutine Is Suspended

`WaitForResponse()` uses `async_initiate` + `co_await` — the coroutine is suspended until the response arrives.

### Step 5: CoreDispatcher Forwards to Router

[CoreDispatcher](Core-CoreDispatcher) sees a request task → `Router.RouteTask()`.

### Step 6: Router Computes the Owner

[Router](Router): `owner = std::hash<std::string>{}(key) % num_cores`

**Two scenarios:**
- **Local** (owner == Core 0): `local_execute(task)` → KvExecutor directly;
- **Remote** (owner == Core N): `workers_[N]->PushTask(task)` → transport.

### Step 7: Transport (If Remote)

[Worker](Core-Worker): the task is placed in the target core's `ConcurrentQueue`, and `eventfd` wakes its event loop.

### Step 8: KvExecutor Executes

On the owner core, [KvExecutor](Execution-KvExecutor) calls [StorageEngine](Storage-StorageEngine):
- `GET_REQUEST` → `storage.Get(key)`
- `SET_REQUEST` → `storage.Set(key, value)`

### Step 9: Response Returns to Core 0

KvExecutor builds a response task and sends it through `workers_[0]->PushTask()`.

### Step 10: CoreDispatcher → GrpcHandler

CoreDispatcher recognizes a response task → `GrpcHandler.ResumeCoroutine(request_id, response)`.

### Step 11: Coroutine Resumes

`RequestTracker.Fulfill()` calls the completion handler → coroutine resumed → protobuf response built → `rpc.finish()`.

## request_id Lifetime

```
Allocate → [in Task.request_id] → transport → [in response.request_id] → Fulfill → Free
```

Generation is incremented on Free, preventing ABA when the slot is reused.

## See Also

- [Transaction-Flow](Transaction-Flow) — transactional request flow through 2PC
- [Architecture-Overview](Architecture-Overview) — overall architecture
- [gRPC-API](gRPC-API) — Get and Set API methods
