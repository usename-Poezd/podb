# Design-MVCC-Transactions — Transaction model design

> This document records the architectural decisions and rationale for MVCC, 2PC, OCC, and the ACID model in `podb`.

## Target formula

```
MVCC for snapshot reads
+ write intents in shard-local storage
+ optimistic validation at PREPARE
+ 2PC coordinated by Core 0
+ WAL for durability
+ snapshot + replay for recovery
```

## Glossary

| Term | Definition |
|--------|------------|
| **Atomicity** | Either all operations of a transaction are applied, or none are |
| **Consistency** | After COMMIT, the database is in a valid logical state |
| **Isolation** | Concurrent transactions do not disrupt each other's observed view |
| **Durability** | After a successful COMMIT, data survives a crash |
| **Coordinator** | Component managing the distributed transaction lifecycle (Core 0) |
| **Participant** | Owner core for specific keys; stores intents and participates in PREPARE/COMMIT/ABORT |
| **MVCC** | Multi-Version Concurrency Control — multiple committed versions are stored for one key; reads select the visible version by `snapshot_ts` |
| **Intent** | An uncommitted value version created by a transaction; visible only to its own transaction |
| **OCC** | Optimistic Concurrency Control — conflict validation at PREPARE, not at every READ |
| **2PC** | Two-Phase Commit: PREPARE (everyone validates) → COMMIT/ABORT (the coordinator decides) |

## Why this combination

- **MVCC** provides snapshot reads and repeatable reads — readers do not block writers;
- **Intents** let the client see its own writes before COMMIT (read-your-own-writes);
- **OCC** avoids turning every READ into strict lock-step — optimistic execution, validation only at COMMIT;
- **2PC** is needed for atomicity across cores — a multi-key transaction involves multiple owner cores;
- **WAL** provides durability;
- **Snapshot + replay** makes recovery fast and practical.

### The difference between OCC and 2PC

They solve different problems:

```
OCC: "can this transaction commit now?"
     → local validation on each participant

2PC: "how do we make all participants reach the same decision?"
     → coordination protocol between cores
```

OCC does not replace 2PC, and 2PC does not replace validation. They complement each other.

## Storage model: intents vs write-set overlay

A deliberate choice was made: **store staged writes directly in shard-local MVCC storage as intents** (rather than a separate write-set overlay in TxContext).

```
key A:
  [commit_ts=90,  value=10, status=COMMITTED]
  [commit_ts=105, value=12, status=COMMITTED]
  [tx_id=42,      value=15, status=INTENT]
```

**Why:**
- the participant core sees the full local state for the key;
- simpler local conflict detection on the owner core;
- easier to model recovery and in-doubt transactions;
- close to a Percolator/TiKV-style model.

**Trade-offs:**
- more complex visibility rules;
- an explicit transaction status table is needed (tx_intents_, tx_read_set_);
- cleaning up aborted/stale intents is a separate task (reaper + GC).

## Visibility rules

### Read-your-own-writes

```
READ(key, tx):
  1. if own intent(tx, key) exists → return it
  2. otherwise find the latest committed version ≤ snapshot_ts
```

### Visibility of other transactions' intents

Other transactions' intents are **not visible** to ordinary reads:

```
A:
  committed v90 = 10
  intent tx42   = 15

read(A, tx42) → 15      (own intent)
read(A, tx50) → 10      (another transaction's intent is not visible)
```

This is a fundamental invariant of the entire model.

## Isolation levels

### Read Uncommitted
**Not supported.** If storage contains other transactions' intents, Read Uncommitted breaks the clean visibility model. This is a poor trade-off for a transactional KV engine.

### Read Committed
Each statement reads the latest committed version **as of the start of the statement**, plus its own intents. A repeated read may return a new value if someone committed between calls.

### Snapshot Isolation (implemented)
One `snapshot_ts` is assigned at BEGIN, and the **entire transaction** reads only committed versions `≤ snapshot_ts`, plus its own intents. Repeated reads always return the same result.

```
BEGIN tx42 snapshot=100

A:
  v90 = 10, v105 = 20

tx42 reads A → 10
tx42 reads A again → still 10
```

This is the natural primary mode for the chosen architecture.

### Serializable (future)
MVCC does not automatically provide Serializable isolation. Additional `rw` conflict detection is needed:
- read set tracking (already implemented: `tx_read_set_`);
- validation at PREPARE (ready for extension);
- in the future: predicate/range tracking or SSI-style logic.

```
MVCC + intents + OCC + 2PC → Snapshot Isolation
+ rw validation / extra conflict logic → path to Serializable
```

## Why the coordinator is on Core 0

Each key has exactly one owner core — this works well for single-key operations. But a multi-key transaction involves several cores:

```
key A → Core 1
key B → Core 3
key C → Core 2
```

Who guarantees that all three changes commit as a whole? A coordinator is needed. Core 0 is the natural candidate: it is already the sole ingress point and accepts all external RPCs.

**Coordinator responsibilities:**
- creates `tx_id` and `snapshot_ts`;
- tracks the participant list;
- collects YES/NO votes at PREPARE;
- makes the final COMMIT/ABORT decision;
- stores the transaction table;
- performs recovery and reaping.

## Conflict resolution

### Main principle

A conflict for a specific key is **always resolved by that key's owner core**. The coordinator only collects participant decisions:

```
per-key conflict detection = local on owner-core
global tx outcome          = coordinator on Core 0
```

### Write-Write conflict: no-wait policy

If the key already has an active intent from another transaction, a conflict occurs immediately:

```
Tx42 writes A → intent created
Tx50 writes A → sees foreign intent → immediate WRITE_CONFLICT
```

**Advantages of no-wait:**
- very simple;
- no deadlock queueing;
- a good fit for the project.

**Disadvantage:** a higher chance of abort under contention.

### Priority + retry-backoff: mitigating (not eliminating) starvation

No-wait resolves write-write conflicts strictly by arrival: whoever installed the intent first wins. The transaction's age/importance is not considered at all — unlike, for example, CockroachDB's push mechanism, where an older transaction can displace (abort) a younger one holding the required intent. As a result, a long transaction persistently retrying the same write against a stream of short writers on a hot key can theoretically lose forever (livelock): it has neither priority nor the right to displace another transaction's intent.

A low-cost first step against starvation has been implemented — **explicit priority + adaptive retry-backoff**, without changing the conflict resolution rule itself (`WriteIntent` remains no-wait):

- `BeginTransaction` accepts an optional `priority` (uint32, `0` = unspecified → the server assigns `kTxPriorityNormal = 500`; see `src/core/backoff.h`). Priority is bound to `tx_id` for the entire transaction lifecycle and is not reset by repeated `Execute` calls — only by a new `Begin()`.
- Each write-write conflict (`TX_EXECUTE_SET_REQUEST` → `WRITE_CONFLICT`) is counted in `StorageEngine::conflict_streaks_` (a per-tx counter of consecutive conflicts, `NoteWriteIntentOutcome`) and used to calculate `retry_after_ms` — exponential backoff with jitter, **inversely proportional to priority** (`ComputeBackoffMs`): a high-priority transaction (for example, a long analytical one) receives a shorter backoff and, on average, more often manages to acquire the intent before a stream of low/normal-priority short-lived writers.
- `retry_after_ms` is returned to the client in `ExecuteResponse` — it is a hint, not enforcement; the server itself does not block or delay anything.

**Explicitly does not guarantee freedom from starvation.** This is statistical mitigation (desynchronizing retries through jitter + shifting the odds through priority), not a hard guarantee such as full wound-wait/push would provide (comparing priorities + forcibly aborting the current intent owner through the coordinator). Such a push mechanism is not yet implemented: it requires a new participant-core → coordinator channel ("abort tx=Y, you were displaced by higher-priority tx=X"), which does not currently exist — there is only `coordinator → participant` (`PREPARE`/`FINALIZE`). If starvation prevention must be guaranteed rather than probabilistic, this is the next step.

### Read-Write conflict

Under Snapshot Isolation: reads use the snapshot and ignore other transactions' intents, so `ww` conflict detection is sufficient.

Under Serializable: `rw` conflicts must additionally be detected through read set validation at PREPARE.

## What OCC validates (PREPARE)

At PREPARE, each participant checks:
1. Whether write intents conflict with other transactions;
2. Whether all local transaction intents are in place (have not been displaced);
3. Whether PREPARE can be written durably.

For YES — write PREPARE to WAL + `fdatasync()` before sending the vote.

## Client API: why not batch

If the client needs intermediate results (read → compute → write), the interface must be stateful. `ExecuteBatchAtomic` does not expose intermediate operation results. A transaction handle was therefore chosen:

```python
tx = db.begin_transaction(isolation="SNAPSHOT")
a = db.get(tx.id, "account:A")
db.set(tx.id, "account:A", a - 10)
b = db.get(tx.id, "account:B")
db.set(tx.id, "account:B", b + 10)
db.commit(tx.id)
```

The client must be prepared to retry on an optimistic conflict:

```python
while True:
    tx = db.begin_transaction(isolation="SNAPSHOT")
    try:
        # ... operations ...
        db.commit(tx.id)
        break
    except TransactionConflict:
        db.rollback(tx.id)
        continue
```

## Stale transactions: types and handling

| Type | Description | Rule |
|-----|----------|---------|
| ACTIVE expired | The client started a tx but disappeared | `lease_timeout` (30s) → coordinator aborts |
| PREPARED stuck | The participant voted YES, but the final decision did not arrive | Cannot simply delete — resolve through coordinator |
| IN-DOUBT | An intent/PREPARE exists after a crash, but the outcome is unclear | Resolve using the coordinator decision from WAL |

**Key rule for intents:**

```
cleanup only when tx outcome is known:
  ABORTED   → delete intent
  COMMITTED → promote/finalize
  ACTIVE expired → ask coordinator to abort
  PREPARED → resolve via coordinator / WAL
```

A participant **must not** delete an intent solely based on age — only when the outcome is known.

## WAL design: why per-core

Per-core WAL (`core_0.wal`, `core_1.wal`, ...) best fits the thread-per-core model:
- one writer per shard — no contention;
- no shared mutable log state;
- recovery is split by core;
- one write path: `append → fsync → apply`.

**What is recorded:**
- BEGIN tx / transaction metadata;
- INTENT (local operation / intent creation);
- PREPARE;
- coordinator decision COMMIT/ABORT;
- participant finalize COMMIT/ABORT;
- checkpoint metadata.

## Recovery design when the core count changes

### Why normal recovery breaks

Old snapshots/WAL were written with `owner_old = hash(key) % old_num_cores`. Restarting with a new core count changes routing — some keys must move.

### Default behavior: fail-fast

```
stored_num_cores != configured_num_cores
  → refuse normal recovery
  → require --repartition-on-recovery
```

Safest default: otherwise, the database could start with an incorrect layout and suffer silent corruption.

### Repartition recovery pipeline

```
1. Recover old topology to last consistent state
2. Resolve in-doubt transactions under OLD topology rules
3. Materialize committed state (latest committed per key)
4. Rehash keys: owner_new = hash(key) % new_num_cores
5. Build fresh snapshots/WAL baseline for new topology
6. Start serving traffic
```

**Invariants:**
1. **No live traffic** until completion;
2. **Old topology first** — all PREPARE/COMMIT/ABORT records are processed under the old num_cores;
3. **Only committed state** moves — not intents;
4. **Fresh durability boundary** — new snapshots/WAL, not a continuation of the old ones;
5. **Topology metadata** is part of the durability contract.

**MVCC history during repartition:** only the latest committed version per key is transferred. After a crash, no live reader snapshots remain, so history is unnecessary. For time-travel/CDC in the future: `--repartition-preserve-history=true`.

## Implementation roadmap (status)

| Stage | Description | Status |
|------|----------|--------|
| 1 | Transactional API skeleton (proto, tx_id, coordinator) | ✅ Implemented |
| 2 | MVCC + intents (storage versioning, visibility) | ✅ Implemented |
| 3 | OCC validation + 2PC (prepare, vote, finalize) | ✅ Implemented |
| 4 | WAL + recovery (per-core WAL, checkpoint, replay) | ✅ Implemented |
| 5 | Stale tx management (heartbeat, lease, reaper) | ✅ Implemented |
| 5.5 | Topology change recovery (repartition) | ✅ Implemented |
| 6 | Stronger isolation (rw validation → Serializable) | 🔜 Future |

## Final model

```
Client
  → BeginTransaction() → tx_id, snapshot_ts
  → Execute(tx_id, op)
       → Core 0 coordinator
       → owner core participant
       → read committed version or own intent
       → write intent for writes
  → Commit(tx_id)
       → PREPARE on all participants
       → OCC validation
       → all YES ⇒ COMMIT
       → any NO  ⇒ ABORT
       → participants finalize intents
       → WAL guarantees durability
  → Crash?
       → snapshot load
       → WAL replay
       → resolve in-doubt tx
```

## See also

- [Transaction-TxCoordinator](Transaction-TxCoordinator) — coordinator implementation
- [Storage-StorageEngine](Storage-StorageEngine) — MVCC storage implementation
- [Transaction-Flow](Transaction-Flow) — complete transaction flow
- [Recovery](Recovery) — crash recovery implementation
- [WAL](WAL) — write-ahead log implementation
