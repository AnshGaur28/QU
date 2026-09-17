# QU — Requirements

**Product:** QU (durable task queue)  
**Version:** V1  
**Related:** [SPEC.md](SPEC.md) · [ROADMAP.md](ROADMAP.md)  
**Last updated:** 2026-09-18

What the product must do. Implementation detail lives in the spec; sequencing lives in the roadmap.

---

## Legend

- **Done** — implemented and covered by current core tests
- **Partial** — structure/config/API exists, behavior incomplete
- **Todo** — not implemented yet
- ❌ = fixed behavior · ⚙️ = configurable

---

## Functional requirements

| # | Requirement | Configurable? | What it should do | V1 status | Notes |
|---|-------------|---------------|-------------------|-----------|-------|
| 1 | **Unique Task ID** | ❌ | Every submitted task gets a globally unique ID | Partial | Primary key enforces uniqueness; caller still supplies `id` (no auto-generate yet) |
| 2 | **Task Persistence** | ⚙️ Implementation choice | Accepted tasks survive queue/server restart | Done | SQLite via `TaskStore`; recovery on `Queue` construct |
| 3 | **Task State** | ❌ | Track `PENDING → RUNNING → SUCCESS/FAILED/DLQ` | Partial | Enum + `PENDING`/`RUNNING` transitions exist; terminal paths not wired |
| 4 | **Enqueue** | ❌ | Producer can submit a task | Done | `Queue::enqueue()` forces `PENDING`, then `enqueueIfCapacity()` |
| 5 | **Task Delivery** | ❌ | Queue delivers tasks to available workers | Partial | `receive()` delivers from deque; no worker pool yet |
| 6 | **Worker Acknowledgement** | ❌ | Worker confirms it has taken responsibility | Partial | `receive()` claims by writing `RUNNING` (implicit ack-of-delivery) |
| 7 | **Completion ACK** | ❌ | Worker confirms successful completion | Todo | Next Phase 3 item: `RUNNING → SUCCESS` |
| 8 | **Heartbeat / Lease** | ❌ | Worker periodically proves it is still alive | Todo | `visibilityTimeout` in config only |
| 9 | **Re-delivery** | ❌ | If lease expires, task becomes available again | Todo | Depends on leases |
| 10 | **Failure Handling** | ❌ | Explicit worker failures follow retry policy | Todo | `maxRetries` in config only |
| 11 | **DLQ** | ⚙️ | Permanently failed tasks can be isolated | Partial | `enableDLQ` + `TaskState::DLQ` exist; no move-to-DLQ path |
| 12 | **Producer Status** | ❌ | Producer can determine what happened to its task | Partial | `findById()` exists; no public producer API yet |
| 13 | **Concurrency Control** | ⚙️ | Limit simultaneous worker processing | Todo | `workerConcurrency` in config only |
| 14 | **Backpressure** | ⚙️ | Prevent producers from overwhelming the queue | Done | `maxQueueSize` + atomic capacity check |
| 15 | **Observability** | ❌ | Expose task/worker/queue metrics | Todo | Later phase |
