# Core-Worker — Core runtime

## What it is

`Worker` (`src/core/worker.h`) is the runtime infrastructure for each core. It manages the event loop, gRPC server (Core 0 only), task queue, and CPU affinity.

## Why it is needed

The thread-per-core model requires each thread to:
- run its own event loop (no shared thread pool);
- be pinned to a specific CPU (`pthread_setaffinity_np`);
- receive tasks from other cores without locks;
- additionally serve external gRPC on Core 0.

`Worker` encapsulates all of this without knowing the GET/SET/TX business logic.

## How it works

### Two operating modes

```mermaid
graph LR
    subgraph "Core 0 — Ingress"
        GRPC["gRPC Server<br/>agrpc::GrpcContext"]
        IO0["boost::asio::io_context"]
        Q0["ConcurrentQueue<br/>+ eventfd"]
        GRPC --- IO0
        IO0 --- Q0
    end

    subgraph "Core 1..N — WorkerOnly"
        IO1["boost::asio::io_context"]
        Q1["ConcurrentQueue<br/>+ eventfd"]
        IO1 --- Q1
    end
```

| Mode | Core | gRPC | Event Loop | Task Queue |
|-------|------|------|-----------|------------|
| `Ingress` | Core 0 | Yes | `io_context` + `grpc_context` | Yes (for responses) |
| `WorkerOnly` | 1..N | No | Only `io_context` | Yes (for requests) |

### Inter-core transport: ConcurrentQueue + eventfd

```mermaid
sequenceDiagram
    participant S as Sender (any core)
    participant Q as ConcurrentQueue
    participant EFD as eventfd
    participant R as Receiver Worker

    S->>Q: enqueue(Task)
    S->>EFD: write(1) — wake notification
    EFD-->>R: async_read_some triggers
    R->>Q: dequeue all tasks (drain)
    R->>R: task_processor_(task) for each
    R->>EFD: async_read_some (re-arm)
```

- **ConcurrentQueue** (`moodycamel::ConcurrentQueue`) — lock-free queue, wait-free push;
- **eventfd** — a kernel wake-up primitive (`EFD_NONBLOCK | EFD_SEMAPHORE`);
- **Drain-on-wake** — when awakened, the worker reads **all** tasks from the queue, not one at a time;
- **stream_descriptor** — a boost::asio wrapper for integrating eventfd into the event loop.

### CPU Affinity

```cpp
void SetCpuAffinity() {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id_, &cpuset);
    pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
}
```

- Pins the thread to a specific hardware core;
- Reduces context switches and improves cache locality;
- Requires `--privileged` in Docker (or `CAP_SYS_NICE`).

### Cache-line alignment

```cpp
class alignas(64) Worker { ... };
```

`alignas(64)` prevents false sharing — Worker objects for different cores do not share a cache line.

### Startup barrier

The readiness barrier ensures that the gRPC server does not start accepting requests until all worker cores are ready:

```
main():
  workers[1..N]->Start()       // start threads
  for each worker:
    while(!worker->IsReady())  // spin-wait on atomic<bool>
      yield()
  workers[0]->StartSync()     // start Core 0 (gRPC)
```

## Public API

### Constructor and lifecycle

```cpp
Worker(int core_id, WorkerMode mode, int port);
~Worker();              // Stops the event loop, closes eventfd

void Start();           // Starts the worker in a separate thread
void StartSync();       // Starts the event loop in the current thread (for Core 0)
void Stop();            // Signals a stop, shuts down gRPC
void Join();            // Waits for the thread to finish
bool IsReady() const;   // atomic: true when the event loop has started
```

### gRPC (Ingress only)

```cpp
void RegisterGrpcService(grpc::Service* service);
    // Registers the gRPC service (no-op on WorkerOnly)

void AddStartupTask(std::function<void()> task);
    // Initialization task after gRPC starts (no-op on WorkerOnly)

agrpc::GrpcContext& GetGrpcContext();
    // gRPC context for async operations (assert on WorkerOnly)

boost::asio::io_context& GetIoContext();
    // Event loop context (available in both modes)
```

### Task transport

```cpp
void SetTaskProcessor(std::function<void(Task)> processor);
    // Sets the callback for processing incoming tasks.
    // Core 0: processor = CoreDispatcher::Dispatch
    // Cores 1..N: processor = Router::RouteTask

void PushTask(Task task);
    // Enqueues the task and wakes the worker through eventfd.
    // Thread-safe, lock-free, callable from any core.
```

## Relationships with other modules

| Module | Interaction |
|--------|---------------|
| `main.cpp` | Creates a Worker for each core, configures task_processor |
| [Router](Router) | Calls `PushTask()` to send a task to a remote core |
| [Execution-KvExecutor](Execution-KvExecutor) | Calls `PushTask()` through a callback to send the response back |
| [Handlers-GrpcHandler](Handlers-GrpcHandler) | Registered through `RegisterGrpcService()` and `AddStartupTask()` |
| [Core-CoreDispatcher](Core-CoreDispatcher) | Set as `task_processor` on Core 0 |

## See also

- [Architecture-Overview](Architecture-Overview) — the role of Worker in the overall architecture
- [Router](Router) — routing tasks between cores through Worker
- [Core-CoreDispatcher](Core-CoreDispatcher) — task processing on Core 0
- [Build-Deploy](Build-Deploy) — `--privileged` for CPU affinity in Docker
