# QU — Roadmap

**Product:** QU (durable task queue)  
**Version:** V1  
**Current phase:** Phase 3 — Queue Engine  
**Related:** [REQUIREMENTS.md](REQUIREMENTS.md) · [SPEC.md](SPEC.md)  
**Last updated:** 2026-09-20

What to build next, and what’s already done. Requirements and design live in the other docs.

---

## Status summary

V1 Phase 3 now uses **reservation-based bounded prefetch**:

```text
PENDING → RESERVED (QU node) → RUNNING (worker) → SUCCESS/FAILED/DLQ
```

Local `pendingTasks` holds **only RESERVED** tasks (size ≤ `prefetchSize`).

| Area | Status |
|------|--------|
| Ordering + sequence | Done |
| Atomic `enqueueIfCapacity()` | Done |
| `reserveBatch()` (no N+1 `findById`) | Done |
| Atomic `claimReserved()` | Done |
| `releaseExpiredReservations()` + local cleanup | Done |
| Bounded prefetch / refill / recover | Done |
| Completion ACK / FAIL | Not started |
| Worker lease reaper / heartbeat | Not started (fields set on claim) |
| Worker runtime / HTTP API | Later phases |

---

## Phases

```text
PHASE 1  Foundation
    ↓
PHASE 2  Persistence
    ↓
PHASE 3  Queue Engine          ← current (V1)
    ↓
PHASE 4  Service / API
    ↓
PHASE 5  Worker Execution
    ↓
PHASE 6  Reliability
    ↓
PHASE 7  Distributed System
    ↓
PHASE 8  Production / Scale
```

| Phase | Focus | V1 goal |
|-------|--------|---------|
| **1 — Foundation** | Types, config, project layout | Done |
| **2 — Persistence** | SQLite `TaskStore`, schema, CRUD | Done |
| **3 — Queue Engine** | Reserve/claim/prefetch; then ACK/FAIL | **In progress** |
| **4 — Service / API** | HTTP (or similar) producer/worker surface | Not started |
| **5 — Worker Execution** | Worker loop, execute handlers | Not started |
| **6 — Reliability** | Heartbeat, lease expiry, re-delivery, retries, DLQ | Not started |
| **7 — Distributed System** | Multi-process / multi-node coordination | Not started |
| **8 — Production / Scale** | Metrics, ops, hardening | Not started |

---

## Phase 3 checklist

- [x] `Ordering` (`FIFO` / `NONE`)
- [x] Sequence handling
- [x] Atomic `enqueueIfCapacity()`
- [x] `readTaskFromStatement()`
- [x] `reserveBatch()` atomic + full-row SELECT (no N+1)
- [x] `claimReserved()` atomic `RESERVED → RUNNING`
- [x] `releaseExpiredReservations()`
- [x] Local buffer expiry cleanup
- [x] `Queue::enqueue()` persists `PENDING` then `maybeRefill`
- [x] `Queue::receive(workerId)` claims via reservation
- [x] `Queue::recover()` = release expired + refill
- [x] Tests: FIFO, restart, capacity, RUNNING skip, dup id, reserved-only buffer, expiry
- [ ] Completion ACK (`RUNNING → SUCCESS`)
- [ ] Failure path (`RUNNING → FAILED` / retry / DLQ handoff)

**Next:** ACK, then FAIL/retry handoff, before leaving Phase 3.

---

## Verified behaviors

Smoke tests in `app/main.cpp` cover:

1. FIFO `enqueue(A,B,C)` → `receive` → `A,B,C` as `RUNNING` with attempt/lease fields
2. Restart after reservation expiry → FIFO recovery via release + refill
3. `maxQueueSize = 2` → third enqueue rejected (`PENDING+RESERVED` capacity)
4. `receive` is `RESERVED → RUNNING`; restart does not recover `RUNNING`
5. Duplicate task IDs rejected
6. Enqueue does not put raw `PENDING` into the local buffer
7. Expired local reservations are discarded; DB reaper + refill restores delivery
