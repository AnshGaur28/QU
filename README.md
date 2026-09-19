# QU

Durable in-process task queue (C++20 + SQLite).

**Version:** V1  
**Phase:** 3 — Queue Engine

QU persists tasks to SQLite and keeps a **bounded local buffer of RESERVED tasks**.

Ownership: `PENDING → RESERVED (QU node) → RUNNING (worker)`.

## Docs

| Doc | Purpose |
|-----|---------|
| [REQUIREMENTS.md](REQUIREMENTS.md) | What the product must do |
| [SPEC.md](SPEC.md) | Architecture, invariants, APIs |
| [ROADMAP.md](ROADMAP.md) | Phases and progress |

## What’s working (Phase 3)

- `enqueue()` — durable `PENDING`, then refill reserved buffer
- `reserveBatch()` — atomic prefetch into local deque (`≤ prefetchSize`)
- `receive(workerId)` — atomic `claimReserved` (`RESERVED → RUNNING`)
- Reservation expiry reaper + local buffer cleanup
- Backpressure via `maxQueueSize` on `PENDING + RESERVED`
- Ordering: `FIFO` or `NONE`

Not yet: completion ACK/FAIL, RUNNING lease reaper/heartbeat, workers, HTTP API.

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

Covers FIFO order, restart recovery, capacity rejection, `PENDING → RUNNING`, and duplicate IDs.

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
