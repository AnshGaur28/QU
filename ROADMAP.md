# QU — Roadmap

**Product:** QU (durable task queue)  
**Version:** V1  
**Current phase:** Phase 4 — Service / API  
**Related:** [REQUIREMENTS.md](REQUIREMENTS.md) · [SPEC.md](SPEC.md)  
**Last updated:** 2026-10-08

What to build next, and what’s already done. Requirements and design live in the other docs.

---

## Status summary

Phase 3 queue engine is done. One process owns SQLite and a bounded buffer of `RESERVED` tasks.

```text
PENDING → RESERVED (QU node) → RUNNING (worker) → SUCCESS
                                              ↘ PENDING (retry) / FAILED / DLQ
```

| Area | Status |
|------|--------|
| Ordering + sequence | Done |
| Atomic `enqueueIfCapacity()` | Done |
| `reserveBatch()` (no N+1 `findById`) | Done |
| Atomic `claimReserved()` | Done |
| `releaseExpiredReservations()` + local cleanup | Done |
| Bounded prefetch / refill / recover | Done |
| Completion ACK (`RUNNING → SUCCESS`, idempotent) | Done |
| FAIL → retry, or `FAILED` / `DLQ` at `maxRetries` | Done |
| Lease reaper (`lease_until` or `execution_deadline`) | Done |
| `heartbeat` extends `lease_until` up to `execution_deadline` | Done |
| HTTP producer/worker API | Next — Phase 4 |
| Worker runtime | Later — Phase 5 |

Maintenance and `recover()` release expired reservations and expired running claims before refill.

---

## Phases

```text
PHASE 1  Foundation
    ↓
PHASE 2  Persistence
    ↓
PHASE 3  Queue Engine          done
    ↓
PHASE 4  Service / API         ← current (V1)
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
| **3 — Queue Engine** | Reserve, claim, prefetch, ACK/FAIL, lease, heartbeat | Done |
| **4 — Service / API** | HTTP (or similar) producer/worker surface | **Not started** |
| **5 — Worker Execution** | Worker loop, execute handlers, periodic heartbeat | Not started |
| **6 — Reliability** | Lease, retry, and DLQ behavior beyond the single process | Not started |
| **7 — Distributed System** | Multi-process / multi-node coordination | Not started |
| **8 — Production / Scale** | Metrics, ops, hardening | Not started |

Phase 6’s in-process behavior already lives in the queue: heartbeat, lease expiry, redelivery, retries, and DLQ. What remains is that behavior once a worker runtime and more than one process exist. `workerConcurrency` is still config only.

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
- [x] `Queue::recover()` releases expired reservations and leases, then refills
- [x] `Queue::ack()` `RUNNING → SUCCESS` (duplicate ack is idempotent)
- [x] `Queue::fail()` retries the group head, or parks it in `FAILED` / `DLQ`
- [x] `releaseExpiredLeases()` on maintenance and recover, before refill
- [x] Execution deadline releases a claim even if `lease_until` is still ahead
- [x] `Queue::heartbeat()` extends `lease_until` only while the claim is valid
- [x] Tests: FIFO, restart, capacity, dup id, reserved buffer, reservation expiry, ack, fail, lease, DLQ, deadline, heartbeat

**Next:** Phase 4 — HTTP (or similar) so a producer and a worker can call this queue without linking the C++ API.

---

## Phase 4 checklist

- [ ] Process that serves the queue outside the smoke-test binary
- [ ] Submit a task and learn its id
- [ ] Receive a task for a `workerId`
- [ ] Ack, fail, and heartbeat using `taskId` + `attempt_id`
- [ ] Read task status (`findById` exists; no public producer API yet)

---

## Verified behaviors

Smoke tests in `app/main.cpp` cover:

1. FIFO `enqueue(A,B,C)` → `receive` → `A,B,C` as `RUNNING` with attempt/lease fields
2. Restart after reservation expiry → FIFO recovery via release + refill
3. `maxQueueSize = 2` → third enqueue rejected (`PENDING+RESERVED` capacity)
4. `receive` is `RESERVED → RUNNING`; an unexpired `RUNNING` claim is not recovered on restart
5. Duplicate task IDs rejected
6. Enqueue does not put raw `PENDING` into the local buffer
7. Expired local reservations are discarded; DB reaper + refill restores delivery
8. Ack of the group head unblocks the next task; a later ack of the same attempt is idempotent
9. Fail retries the same group head with a new attempt
10. Expired `lease_until` returns the task to `PENDING` and the next `receive` delivers it again
11. Expired lease at `maxRetries` moves the task to `DLQ`
12. `execution_deadline` releases a task whose `lease_until` is still ahead
13. Heartbeat moves `lease_until` forward for the same attempt; a heartbeat after expiry is rejected
