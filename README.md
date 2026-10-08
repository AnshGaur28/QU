# QU

Durable in-process task queue (C++20 + SQLite).

**Version:** V1  
**Phase:** 4 — Service / API

QU persists tasks to SQLite and keeps a **bounded local buffer of RESERVED tasks**.

Ownership: `PENDING → RESERVED (QU node) → RUNNING (worker) → SUCCESS`, or back to `PENDING` / `FAILED` / `DLQ`.

## Docs

| Doc | Purpose |
|-----|---------|
| [REQUIREMENTS.md](REQUIREMENTS.md) | What the product must do |
| [SPEC.md](SPEC.md) | Architecture, invariants, APIs |
| [ROADMAP.md](ROADMAP.md) | Phases and progress |

## What’s working (Phase 3 engine)

- `enqueue()` — durable `PENDING`, then refill reserved buffer
- `reserveBatch()` — atomic prefetch into local deque (`≤ prefetchSize`)
- `receive(workerId)` — atomic `claimReserved` (`RESERVED → RUNNING`)
- `ack()` — `RUNNING → SUCCESS`, idempotent for the same attempt
- `fail()` — retry, or `FAILED` / `DLQ` when `maxRetries` is spent
- `heartbeat()` — extends `lease_until` up to `execution_deadline` while the claim is valid
- Reservation expiry and running-lease reaper, including the execution deadline
- Backpressure via `maxQueueSize` on `PENDING + RESERVED`
- Ordering: `FIFO` or `NONE`

Not yet: HTTP API, worker runtime. Progress is in [ROADMAP.md](ROADMAP.md).

## Build

Requires CMake ≥ 3.20, C++20, SQLite3.

```bash
cmake -S . -B build
cmake --build build
```

## Run smoke tests

```bash
./build/qu
```

Covers FIFO order, restart recovery, capacity rejection, ack, fail, lease expiry, DLQ, execution deadline, and heartbeat.

## Formatting

This repo uses **clang-format** (see `.clang-format`) plus EditorConfig.

```bash
# once
brew install clang-format

# format all sources
./scripts/format.sh

# or via CMake
cmake --build build --target format

# check without writing
./scripts/format.sh check
```

In Cursor/VS Code: install the **Clang-Format** extension (`xaver.clang-format`). Project settings enable format-on-save.

## Layout

```text
app/           entry + smoke tests
include/qu/    public headers (queue, tasks, persistence)
src/           Queue + TaskStore implementations
```

## Quick usage sketch

```cpp
qu::TaskStore store("data/qu.db");

qu::QueueConfig config;
config.ordering = qu::Ordering::FIFO;
config.maxQueueSize = 10000;

qu::Queue queue(config, store);

qu::Task task;
task.id = "task-1"; // optional — auto UUID if empty
queue.enqueue(task);

if (auto t = queue.receive("worker-1")) {
    // worker holds RUNNING task (attempt_id, lease_until set)
}
```
