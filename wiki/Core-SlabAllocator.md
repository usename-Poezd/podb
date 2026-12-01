# Core-SlabAllocator — Correlation slot allocator

## What it is

`SlabAllocator` (`src/core/slab_allocator.h`) is a generation-based slot allocator for request IDs. It provides fast and safe allocation/reuse of identifiers, preventing ABA problems.

## Why it is needed

Each incoming gRPC request receives a `request_id` that lives in the system until the response arrives. Once the response is processed, the slot is freed and can be reused for a new request.

### The ABA problem

Without a generation mechanism, the following situation is possible:

1. Request A receives `request_id = 42`;
2. The response to A arrives, slot 42 is freed;
3. Request B receives the same `request_id = 42`;
4. A delayed duplicate of response A arrives with `request_id = 42`;
5. **The duplicate is incorrectly processed as the response to B** — the ABA problem.

### Solution: generation counter

`SlabAllocator` encodes `request_id` as:

```
request_id = (generation << 32) | index
```

Each time a slot is freed, `generation` is incremented. A delayed response with a stale generation will be silently ignored.

## How it works

### Slot structure

```cpp
struct alignas(8) Slot {
    uint32_t next_free_index;  // Next free slot in the free-list
    uint32_t generation;       // Generation counter (incremented on each free)
};
```

### Free-list

Slots are organized as an intrusive linked list:

```mermaid
graph LR
    HEAD["free_head_ = 0"] --> S0["Slot 0<br/>gen=1<br/>next=1"]
    S0 --> S1["Slot 1<br/>gen=0<br/>next=2"]
    S1 --> S2["Slot 2<br/>gen=0<br/>next=3"]
    S2 --> DOTS["..."]
    DOTS --> SN["Slot 65535<br/>gen=0<br/>next=∅"]
```

### Lifecycle

```
1. Allocate()
   - Take a slot from the head of the free-list
   - Return request_id = (slots_[head].generation << 32) | head
   - Move head to next_free_index

2. GetAndFree(request_id)
   - Extract index = request_id & 0xFFFFFFFF
   - Extract generation = request_id >> 32
   - Check: generation == slots_[index].generation?
     - Yes → increment generation, return the slot to the free-list
     - No → stale ID, silently ignore (ABA protection)
```

### ABA protection example

```
Step 1: Allocate() → request_id = 0x00000001_00000042 (gen=1, idx=66)
Step 2: GetAndFree(0x00000001_00000042) → gen matches, slot freed, gen → 2
Step 3: Allocate() → request_id = 0x00000002_00000042 (gen=2, idx=66)
Step 4: Delayed GetAndFree(0x00000001_00000042) → gen=1 ≠ slots_[66].gen=2 → IGNORED
```

## Public API

```cpp
class SlabAllocator {
public:
    explicit SlabAllocator(size_t capacity = 65536);
    // Creates an allocator with capacity slots (65536 by default).
    // Initializes the free-list: each slot points to the next.

    uint64_t Allocate();
    // Allocates a slot, returns request_id = (generation << 32) | index.
    // Throws std::runtime_error if all slots are occupied.

    void GetAndFree(uint64_t request_id);
    // Frees the slot if generation matches.
    // If generation does not match (stale ID), silently ignores it.
    // Increments generation when freeing.
};
```

### Constants

| Constant | Value | Description |
|-----------|----------|----------|
| Default capacity | 65536 | Max. concurrent pending requests |
| Generation | 32 bits | Wraps to zero after 2³² reuses of a single slot |
| Index | 32 bits | 0—65535 |
| `alignas(8)` on Slot | 8 bytes | Alignment for potential atomic operations |

## Relationships with other modules

| Module | How it uses it |
|--------|---------------|
| [Async-RequestTracker](Async-RequestTracker) | Owns `SlabAllocator` for allocating/freeing `request_id` |
| [Handlers-GrpcHandler](Handlers-GrpcHandler) | Obtains a `request_id` for each RPC through `RequestTracker` |

## See also

- [Async-RequestTracker](Async-RequestTracker) — the main consumer of `SlabAllocator`
- [Handlers-GrpcHandler](Handlers-GrpcHandler) — the `request_id` lifecycle in the RPC context
- [Request-Flow](Request-Flow) — the full path of request_id through the system
