# QU — Spec

**Product:** QU (durable task queue)  
**Version:** V1  
**Current phase:** Phase 3 — Queue Engine  
**Related:** [REQUIREMENTS.md](REQUIREMENTS.md) · [ROADMAP.md](ROADMAP.md)  
**Last updated:** 2026-09-18

How the system is designed to work. Product “musts” live in requirements; phase progress lives in the roadmap.

---

## Model

Durable source of truth (SQLite) + in-memory deque cache.

- **SQLite** — authoritative task state and ordering
- **`std::deque`** — fast pending delivery path, rebuilt on restart via `findPending()`

---

## Current V1 architecture (Phase 3)

```text
                  ┌───────────────┐
                  │     Queue     │
                  └───────┬───────┘
                          │
              ┌───────────┴───────────┐
              │                       │
          enqueue()                receive()
              │                       │
              ▼                       ▼
       TaskStore transaction     take deque front
              │                       │
       capacity check             set RUNNING
              │                       │
       sequence generation        update SQLite
              │                       │
           INSERT                pop deque
              │                       │
           COMMIT                    ▼
              │                   return task
              ▼
       push into deque


              RESTART
                 │
                 ▼
          Queue constructor
                 │
                 ▼
              recover()
                 │
                 ▼
       TaskStore.findPending()
                 │
                 ▼
          ORDER BY sequence
                 │
                 ▼
             std::deque
```

---

## Target architecture (full product)

```text
                    ┌─────────────────────┐
                    │      PRODUCER       │
                    └──────────┬──────────┘
                               │
                         enqueue()
                               │
                               ▼
                    ┌─────────────────────┐
                    │        QUEUE        │
                    │                     │
                    │ • Persistence       │
                    │ • Unique Task ID    │
                    │ • State Machine     │
                    │ • Capacity          │
                    │ • Ordering          │
                    └──────────┬──────────┘
                               │
                         claim / deliver
                               │
                               ▼
                    ┌─────────────────────┐
                    │       WORKER        │
                    │                     │
                    │ • Heartbeat         │
                    │ • Execute           │
                    │ • Complete ACK      │
                    └──────────┬──────────┘
                               │
                ┌──────────────┼──────────────┐
                │              │              │
             SUCCESS         FAILURE       TIMEOUT
                │              │              │
                ▼              ▼              ▼
             DONE           RETRY          REQUEUE
                               │
                         retry exhausted?
                          /           \
                        NO             YES
                        │               │
                        ▼               ▼
                      RETRY            DLQ
```

---

## Phase 3 invariants

1. **DB first on enqueue** — deque is updated only after a successful durable insert.
2. **DB first on receive** — deque is popped only after `PENDING → RUNNING` is persisted.
3. **Restart loads only `PENDING`** — `RUNNING` tasks are not re-queued in V1 (leases come later).
4. **FIFO uses `sequence`**, not `created_at` (timestamps can collide).
5. **Capacity is checked inside `BEGIN IMMEDIATE`** together with sequence assignment.
6. **Incoming enqueue always forces `PENDING`** — clears `started_at` / `finished_at`.

---

## Core APIs (current)

| API | Role |
|-----|------|
| `Queue::enqueue(Task)` | Force `PENDING`, durable insert via `enqueueIfCapacity`, then push deque |
| `Queue::receive()` | Front of deque → `RUNNING` in DB → pop → return |
| `Queue::recover()` | Load pending from store (FIFO-ordered when configured) into deque |
| `TaskStore::enqueueIfCapacity` | Atomic capacity + optional sequence + insert |
| `TaskStore::findPending(Ordering)` | Recovery query |
| `TaskStore::update` | Persist state / timestamps / sequence; errors if id missing |

---

## Ordering

```text
Ordering::FIFO  → assign sequence = MAX(sequence)+1; recover ORDER BY sequence ASC
Ordering::NONE  → sequence = NULL; no recovery order guarantee
```

---

## Configurable knobs

Defined on `QueueConfig`:

| Knob | Default | Used in Phase 3? |
|------|---------|------------------|
| `maxQueueSize` | `10000` | Yes — backpressure |
| `ordering` | `Ordering::FIFO` | Yes — sequence + recovery order |
| `visibilityTimeout` | `30s` | No — reserved for leases |
| `maxRetries` | `3` | No — reserved for FAIL path |
| `workerConcurrency` | `5` | No — reserved for worker pool |
| `enableDLQ` | `true` | No — reserved for DLQ path |

---

## Task state machine (V1)

```text
PENDING ──receive()──► RUNNING ──ACK──► SUCCESS      (ACK not implemented yet)
                           │
                           └──FAIL──► FAILED ──► (retry or DLQ later)
```

`TaskState` also includes `INVALID` and `DLQ` for later paths.
