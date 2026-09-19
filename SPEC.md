# QU — Spec

**Product:** QU (durable task queue)  
**Version:** V1  
**Current phase:** Phase 3 — Queue Engine  
**Related:** [REQUIREMENTS.md](REQUIREMENTS.md) · [ROADMAP.md](ROADMAP.md)  
**Last updated:** 2026-09-20

How the system is designed to work. Product “musts” live in requirements; phase progress lives in the roadmap.

---

## Model

Durable source of truth (SQLite) + bounded in-memory reservation buffer.

- **SQLite** — authoritative task state and ordering
- **`pendingTasks` deque** — only `RESERVED` tasks for this QU instance (`size ≤ prefetchSize`)

### Ownership transitions

```text
                    durable DB
                       │
                       │ reserveBatch()
                       ▼
PENDING ───────────► RESERVED
                       │
                       │ claimReserved()
                       ▼
                    RUNNING
                       │
                 ACK / FAIL / timeout
                       ▼
                SUCCESS / PENDING / DLQ
```

---

## Current V1 architecture (Phase 3)

```text
                    SQLite
                 source of truth
                       │
             ┌─────────┴─────────┐
             │                   │
          PENDING             RUNNING
             │                   │
       reserveBatch()       lease/heartbeat (later)
             │                   │
             ▼                   │
         RESERVED                │
             │                   │
       local QU buffer            │
             │                   │
       ┌─────┴─────┐              │
       │           │              │
    expires      worker           │
       │          claims           │
       ▼           │              │
    PENDING        ▼              │
              RUNNING ────────────┘
```

Workers never query SQLite directly — only via `Queue::receive()`.

---

## Phase 3 invariants

1. **Enqueue writes `PENDING` only** — never pushes raw pending into the local deque.
2. **Local deque = RESERVED only**, bounded by `prefetchSize`.
3. **`reserveBatch` is one transaction** — full-row `SELECT` + per-row `UPDATE`; no `findById` N+1.
4. **`claimReserved` is conditional** — requires matching `reservation_id` / `reserved_by` and unexpired `reservation_until`; `sqlite3_changes == 1` or `nullopt`.
5. **DB is authoritative on expiry** — reaper returns `RESERVED → PENDING`; local cleanup is best-effort; failed claims discard stale buffer entries.
6. **Recover** = `releaseExpiredReservations()` then `refill()` (not “load all PENDING”).
7. **FIFO uses `sequence`**, not `created_at`.
8. **Capacity counts `PENDING + RESERVED`**.

---

## Core APIs (current)

| API | Role |
|-----|------|
| `Queue::enqueue(Task)` | Force `PENDING`, durable insert, then `checkAndRefill()` |
| `Queue::receive(workerId)` | Pop RESERVED → `claimReserved` → return RUNNING (or skip stale) |
| `Queue::recover()` | Release expired reservations, clear buffer, refill |
| `TaskStore::enqueueIfCapacity` | Atomic capacity + sequence + insert |
| `TaskStore::reserveBatch` | `PENDING → RESERVED` for this `instanceId` |
| `TaskStore::claimReserved` | Atomic `RESERVED → RUNNING` for worker |
| `TaskStore::releaseExpiredReservations` | Expired `RESERVED → PENDING` |
| `TaskStore::readTaskFromStatement` | Map full task row → `Task` |

---

## Ordering

```text
Ordering::FIFO  → sequence = MAX(sequence)+1; reserve ORDER BY sequence ASC
Ordering::NONE  → sequence = NULL; no order guarantee
```

---

## Configurable knobs

| Knob | Default | Used in Phase 3? |
|------|---------|------------------|
| `maxQueueSize` | `10000` | Yes — backpressure on PENDING+RESERVED |
| `ordering` | `Ordering::FIFO` | Yes |
| `prefetchSize` | `100` | Yes — local buffer cap |
| `prefetchLowWaterMark` | `25` | Yes — refill trigger |
| `reservationTimeout` | `30s` | Yes — QU ownership TTL |
| `visibilityTimeout` | `30s` | Yes — set on claim as `lease_until` |
| `maxExecutionTime` | `300s` | Yes — set on claim as `execution_deadline` |
| `maxRetries` | `3` | No — FAIL path later |
| `workerConcurrency` | `5` | No — worker pool later |
| `enableDLQ` | `true` | No — DLQ path later |

---

## Task state machine (V1)

```text
PENDING ──reserveBatch──► RESERVED ──claimReserved──► RUNNING ──ACK──► SUCCESS
              ▲                │                           │
              │                │ expires                   └──FAIL──► FAILED → retry/DLQ
              └────────────────┘
```

`TaskState` also includes `INVALID` and `DLQ`.
