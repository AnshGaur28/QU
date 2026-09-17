# QU

Durable in-process task queue (C++20 + SQLite).

**Version:** V1  
**Phase:** 3 — Queue Engine

QU persists tasks to SQLite and keeps a fast in-memory pending deque. On restart, pending tasks are recovered (FIFO when configured).

## Docs

| Doc | Purpose |
|-----|---------|
| [REQUIREMENTS.md](REQUIREMENTS.md) | What the product must do |
| [SPEC.md](SPEC.md) | Architecture, invariants, APIs |
| [ROADMAP.md](ROADMAP.md) | Phases and progress |

## What’s working (Phase 3)

- `enqueue()` — force `PENDING`, atomic capacity check, optional FIFO sequence, durable insert, then deque
- `receive()` — claim front task as `RUNNING` in DB, then pop deque
- `recover()` — reload `PENDING` tasks on startup
- Backpressure via `maxQueueSize`
- Ordering: `FIFO` or `NONE`

Not yet: completion ACK/FAIL, leases/heartbeat, workers, HTTP API.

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
task.id = "task-1";
queue.enqueue(task);

if (auto t = queue.receive()) {
    // worker holds RUNNING task
}
```
