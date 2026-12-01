# Core-Clock — Time abstraction

## What it is

The file `src/core/clock.h` defines an abstract interface for obtaining the current time, with two implementations:

- **`SteadyClock`** — a production implementation based on `std::chrono::steady_clock`;
- **`ManualClock`** — a test implementation with manual time control.

## Why it is needed

The transaction coordinator (`TxCoordinator`) depends on time for:

- assigning `snapshot_ts` and `commit_ts`;
- tracking `lease_timeout` (30s) and `stuck_timeout` (10s);
- determining `last_heartbeat_time`;
- purging terminal transactions (60s).

Without a time abstraction, tests would be nondeterministic — dependent on real clock progression. `Clock` allows injecting `ManualClock` in tests and precisely controlling time transitions.

### Why `steady_clock` rather than `system_clock`

`steady_clock` is a monotonic clock that:

- **does not jump backward** during NTP synchronization;
- **does not depend on system settings** (timezone changes, manual adjustments);
- guarantees that `Now()` always returns a value ≥ the previous one.

This is critical for internal timeouts and lease logic.

## How it works

### Class hierarchy

```
Clock (abstract)
├── SteadyClock   — production: steady_clock::now()
└── ManualClock   — tests: manual control
```

### Dependency injection pattern

```cpp
// Production (main.cpp)
SteadyClock clock;
TxCoordinator coordinator(router, resume_fn, wal, &clock);

// Tests
ManualClock clock;
TxCoordinator coordinator(router, resume_fn, nullptr, &clock);
clock.Advance(std::chrono::seconds(31));  // simulate lease expiration
coordinator.ReapStaleTransactions();       // the transaction will be aborted
```

## Public API

### Base class `Clock`

```cpp
class Clock {
public:
    using TimePoint = std::chrono::steady_clock::time_point;
    using Duration = std::chrono::steady_clock::duration;

    virtual ~Clock() = default;
    virtual TimePoint Now() const = 0;
};
```

### `SteadyClock` — production implementation

```cpp
class SteadyClock : public Clock {
public:
    TimePoint Now() const override;
    // Returns std::chrono::steady_clock::now()
};
```

### `ManualClock` — test implementation

```cpp
class ManualClock : public Clock {
public:
    TimePoint Now() const override;
    // Returns the internal value now_

    void Advance(Duration d);
    // Advances now_ by d

    void SetNow(TimePoint tp);
    // Sets now_ to a specific point

private:
    TimePoint now_{std::chrono::steady_clock::now()};
    // Initialized to the real time upon creation
};
```

## Relationships with other modules

| Module | How it is used |
|--------|-----------------|
| [Transaction-TxCoordinator](Transaction-TxCoordinator) | Receives `Clock*` in the constructor for `snapshot_ts`, lease tracking, reaper |
| Tests (`tx_coordinator_test.cpp`, `tx_reaper_test.cpp`) | Inject `ManualClock` for deterministic timeout testing |

## See also

- [Transaction-TxCoordinator](Transaction-TxCoordinator) — the main consumer of `Clock`
- [Core-Task](Core-Task) — the `snapshot_ts`, `commit_ts` fields whose values are determined through `Clock`
