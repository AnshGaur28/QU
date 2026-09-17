# QU — Roadmap

**Product:** QU (durable task queue)  
**Version:** V1  
**Current phase:** Phase 3 — Queue Engine  
**Related:** [REQUIREMENTS.md](REQUIREMENTS.md) · [SPEC.md](SPEC.md)  
**Last updated:** 2026-09-18

What to build next, and what’s already done. Requirements and design live in the other docs.

---

## Status summary

V1 Phase 3 is focused on the **in-process queue engine**: durable enqueue, delivery via `receive()`, restart recovery, FIFO ordering, and capacity backpressure.

| Area | Status |
|------|--------|
| Ordering (`FIFO` / `NONE`) + sequence | Done |
| Atomic `enqueueIfCapacity()` | Done |
| `findPending()` recovery | Done |
| `update()` | Done |
| `Queue::enqueue()` / `receive()` / `recover()` | Done |
| Incoming tasks forced to `PENDING` | Done |
| Completion ACK / FAIL | Not started |
| Heartbeat / lease / re-delivery | Not started |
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
| **3 — Queue Engine** | Enqueue, receive, recover, ordering, capacity; then ACK/FAIL | **In progress** |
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
- [x] `findPending()` for recovery
- [x] `update()`
- [x] `Queue::enqueue()`
- [x] `Queue::receive()`
- [x] `Queue::recover()`
- [x] Tests: restart recovery + FIFO + capacity + RUNNING not recovered + duplicate ID
- [ ] Completion ACK (`RUNNING → SUCCESS`)
- [ ] Failure path (`RUNNING → FAILED` / retry / DLQ handoff)

**Next:** ACK, then FAIL/retry handoff, before leaving Phase 3.

---

## Verified Phase 3 behaviors

Smoke tests in `app/main.cpp` cover:

1. `enqueue(A,B,C)` → receive `A,B,C` (FIFO + sequences `1,2,3`)
2. Restart → pending tasks recovered in FIFO order
3. `maxQueueSize = 2` → third enqueue rejected
4. `receive()` persists `PENDING → RUNNING`
5. Restart does **not** recover `RUNNING` tasks
6. Duplicate task IDs rejected by DB primary key
