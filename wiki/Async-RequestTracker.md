# Async-RequestTracker — Request correlation

## What it is

`RequestTracker` (`src/async/request_tracker.h`) is the request/response correlation layer. It associates an incoming gRPC request with an internal response that may arrive later and from another core.

## Why it is needed

In a thread-per-core architecture, requests and responses are separated in time and space:

1. A gRPC request arrives on Core 0;
2. The task is routed to the owner core (possibly Core 3);
3. The response returns to Core 0 through a queue;
4. The response must be matched to the waiting coroutine.

Without `RequestTracker`, `GrpcHandler` would have to manage the pending-request table itself and connect transport to the coroutine lifecycle.

## How it works

### Full lifecycle

```mermaid
sequenceDiagram
    participant GH as GrpcHandler
    participant RT as RequestTracker
    participant SA as SlabAllocator
    participant CD as CoreDispatcher

    GH->>RT: AllocSlot()
    RT->>SA: Allocate()
    SA-->>RT: request_id (gen=1, idx=42)
    RT-->>GH: request_id

    GH->>RT: SetCompletion(42, handler)
    Note over RT: Stores the completion handler in slot 42

    GH->>CD: Dispatch(task with request_id)
    Note over CD: Task goes to the owner core...<br/>...response returns to Core 0...

    CD->>RT: Fulfill(request_id, response)
    Note over RT: 1. response_slots_[42] = response<br/>2. slab_.GetAndFree(request_id)<br/>3. Calls completion_handlers_[42]()
    RT-->>GH: Completion handler called → coroutine resumed
```

### request_id format

```
request_id = (generation << 32) | index

Bits:  [63..32] generation    [31..0] index
Example: 0x00000001_0000002A = generation 1, index 42
```

### ABA protection

If a delayed response arrives with a stale `request_id`:

```
1. Fulfill(old_request_id) calls slab_.GetAndFree()
2. GetAndFree() extracts generation from request_id
3. Compares it with the slot's current generation
4. No match → silently ignores it (the slot has already been reused)
```

This prevents incorrectly resuming another coroutine.

## Public API

```cpp
class RequestTracker {
public:
    explicit RequestTracker(size_t capacity = 65536);
    // Creates a tracker with capacity slots.

    uint64_t AllocSlot();
    // Allocates a slot, returns request_id = (generation << 32) | index.

    void SetCompletion(uint32_t index, std::function<void()> handler);
    // Stores the completion handler for slot index.
    // Called by GrpcHandler after AllocSlot().

    Task GetResponse(uint32_t index);
    // Returns std::move(response_slots_[index]).
    // Called from the completion handler.

    void Fulfill(uint64_t request_id, Task response);
    // 1. Stores response in response_slots_[index]
    // 2. Frees the slot through slab_.GetAndFree()
    // 3. Calls and clears the completion handler
};
```

### Internal data

```cpp
SlabAllocator slab_;                                      // Generation-based allocator
std::vector<Task> response_slots_;                         // Response storage (65536)
std::vector<std::function<void()>> completion_handlers_;  // Callbacks (65536)
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| [Core-SlabAllocator](Core-SlabAllocator) | Internal component for allocating/freeing request_id |
| [Handlers-GrpcHandler](Handlers-GrpcHandler) | Owns `RequestTracker`; calls `AllocSlot()`, `SetCompletion()` |
| [Core-CoreDispatcher](Core-CoreDispatcher) | Calls `GrpcHandler::ResumeCoroutine()` → `Fulfill()` |

## See also

- [Core-SlabAllocator](Core-SlabAllocator) — generation-based slot allocation
- [Handlers-GrpcHandler](Handlers-GrpcHandler) — the `async_initiate` pattern using RequestTracker
- [Request-Flow](Request-Flow) — the full path of request_id through the system
