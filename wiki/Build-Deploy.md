# Build-Deploy — Build and Run

## Dependencies

The project uses `vcpkg` to manage dependencies. If `VCPKG_ROOT` is not set, `Makefile` uses `/opt/vcpkg`.

### Main Dependencies (`vcpkg.json`)

| Dependency | Purpose |
|-------------|----------|
| `gRPC` | External protocol (gRPC server on Core 0) |
| `Protobuf` | Message serialization |
| `asio-grpc` | Integration of gRPC with boost::asio awaitable coroutines |
| `concurrentqueue` | Lock-free queues between cores (`moodycamel::ConcurrentQueue`) |
| `Boost` | `asio` (event loop), `program_options` (CLI) |
| `jemalloc` | Memory allocator |
| `gtest` | Testing framework (Google Test) |

## Make Targets

```bash
make configure          # CMake + vcpkg, export compile_commands.json
make build              # Parallel build (-j nproc), auto-configure if needed
make test               # Run all GTest tests via ctest
make proto              # Regenerate protobuf/gRPC from proto/service.proto
make clean              # rm -rf build/
make docker-build       # Build Docker image (Ubuntu 24.04 + vcpkg)
make docker-run         # Run with --privileged (for CPU affinity)
```

## CLI Arguments

```bash
./build/db_engine [OPTIONS]
```

| Argument | Short | Type | Default | Description |
|----------|-------|-----|--------------|----------|
| `--cores` | `-c` | int | `min(2, hardware_concurrency)` | Number of worker threads/cores |
| `--port` | `-p` | int | `9906` | TCP port for the gRPC server |
| `--data-dir` | `-d` | string | `./data` | Directory for WAL files and snapshots |
| `--repartition-on-recovery` | — | bool | `false` | Allow offline repartitioning when `--cores` changes |
| `--verbose` | `-v` | bool | `false` | Enable per-request debug logs (`>>>`/`<<<`/`ROUT`/`EXEC`, see [Logging](#logging---verbose)) |
| `--help` | `-h` | flag | — | Show help |

### Run Examples

```bash
# Minimal run (2 cores, port 9906, data in ./data)
./build/db_engine

# Production configuration
./build/db_engine --cores 8 --port 9906 --data-dir /var/lib/podb/data

# Allow repartitioning when the core count changes
./build/db_engine --cores 6 --data-dir ./data --repartition-on-recovery

# Trace each request (for debugging, not for production)
./build/db_engine --cores 2 --verbose
```

## Logging (`--verbose`)

By default, `db_engine` does not log individual requests — `--verbose` enables
per-request debug traces (`>>> GET`, `<<< SET`, `ROUT ... → Core N`, `EXEC
PREPARE tx=...`, etc.) at all hot-path points: `GrpcHandler` (every
Get/Set/Begin/Execute/Commit/Rollback/Heartbeat), `Router` (every
route between cores) and `KvExecutor` (every execution on a core).

This is not free: load testing (`bench/`) and `perf` profiling
showed that unconditional `printf` calls at these points consumed ~2.8% of one
ingress thread's CPU (Core 0) per RPC — the call itself plus the
`__vfprintf_internal → write()` chain. Logging is therefore gated by a single
runtime flag, `db::g_verbose_logging` (`src/core/verbose_log.h`),
set once in `main.cpp` before worker threads start (after that,
it is read-only — no synchronization is needed, with happens-before through
`std::thread::start()`). All calls are wrapped in the `PODB_VLOG(...)` macro
instead of bare `std::printf(...)`:

```cpp
#define PODB_VLOG(...)             \
  do {                             \
    if (::db::g_verbose_logging) { \
      std::printf(__VA_ARGS__);    \
    }                              \
  } while (0)
```

A macro (rather than a wrapper function) is a deliberate choice: when the flag is off,
format arguments are not evaluated at all, rather than simply discarded after
evaluation. Without `--verbose`, the hot-path cost is one
`bool` check, not skipped I/O operations.

Use `--verbose` only for debugging in a development environment — under real
load (hundreds to thousands of RPC/s), it again creates the same ~3% overhead and floods
stdout line by line (which is why `bench/scripts/scale_by_cores.sh` always
redirects `db_engine` output to a file rather than the terminal).

## CMake Module Structure

| Library | Contents | Dependencies |
|-----------|-----------|-------------|
| `db_api` | Generated `.pb.cc` / `.grpc.pb.cc` | gRPC++, protobuf |
| `db_core` | Worker, Task, SlabAllocator, CoreDispatcher, Clock, Types, VerboseLog (header-only) | asio-grpc, concurrentqueue, jemalloc |
| `db_async` | RequestTracker | db_core |
| `db_router` | Router | db_core, db_storage |
| `db_execution` | KvExecutor | db_storage, db_core, db_wal |
| `db_storage` | StorageEngine, VersionedValue | — |
| `db_handlers` | GrpcHandler, ProtoConvert | db_router, db_api, asio-grpc |
| `db_transaction` | TxCoordinator | db_core, db_wal |
| `db_wal` | WalWriter, WalReader, WalRecord, CRC32c | db_core |
| `db_checkpoint` | CheckpointWriter, CheckpointReader | db_wal, db_storage |
| `db_recovery` | RecoveryManager | db_wal, db_checkpoint, db_storage |
| `db_engine` | main.cpp (executable) | all of the above + Boost::program_options |

## Testing

The project contains 13 GTest executables:

| Test | What It Checks |
|------|--------------|
| `storage_mvcc_test` | MVCC: version chains, snapshot isolation, write intents |
| `storage_gc_test` | Garbage collection: watermark, tombstone cleanup |
| `kv_executor_test` | KvExecutor: dispatch of GET/SET/TX operations |
| `kv_executor_wal_test` | KvExecutor: WAL integration |
| `wal_record_test` | WalRecord: serialize/deserialize, CRC32c |
| `wal_writer_test` | WalWriter/Reader: append, sync, recovery |
| `checkpoint_test` | Checkpoint: write/read, atomic pattern |
| `recovery_test` | Recovery: WAL replay, snapshot loading |
| `repartition_test` | Repartition: topology change, key redistribution |
| `tx_coordinator_test` | TxCoordinator: 2PC lifecycle |
| `tx_coordinator_wal_test` | TxCoordinator: WAL integration |
| `tx_reaper_test` | Reaper: stale tx cleanup, lease expiration |
| `smoke_test` | End-to-end smoke test |

```bash
make test  # Run all tests
```

## Docker

```bash
# Build image
make docker-build
# Base image: Ubuntu 24.04, vcpkg at /opt/vcpkg

# Run
make docker-run
# --privileged is required for pthread_setaffinity_np (CPU pinning)
```

### Why `--privileged`

`podb` uses `pthread_setaffinity_np()` to pin each worker thread to a specific CPU. Without `--privileged` (or `CAP_SYS_NICE`), this operation will fail.

## Project Files

| File | Description |
|------|----------|
| `CMakeLists.txt` | Main CMake (C++20, -O3, vcpkg toolchain) |
| `Makefile` | Wrapper around CMake with convenient targets |
| `vcpkg.json` | Dependency declaration |
| `Dockerfile` | Build image |
| `.clang-format` | LLVM style, 100-col limit |
| `.clang-tidy` | Static analysis (clang-analyzer, bugprone, modernize, ...) |
| `.clangd` | LSP configuration (`UnusedIncludes: Strict`) |
| `compile_commands.json` | Symlink to `build/compile_commands.json` (gitignored) |

## Data on Disk

```
data/
├── core_0.wal          # WAL for Core 0 (coordinator + data)
├── core_1.wal          # WAL for Core 1
├── ...
├── core_N.wal          # WAL for Core N
├── core_0.snap         # Checkpoint for Core 0
├── core_1.snap         # Checkpoint for Core 1
├── ...
└── topology.meta       # Topology metadata (num_cores, layout_epoch)
```

## See Also

- [Architecture-Overview](Architecture-Overview) — overall system architecture
- [WAL](WAL) — WAL file format
- [Checkpoint](Checkpoint) — snapshot file format
- [Recovery](Recovery) — recovery process after a crash
