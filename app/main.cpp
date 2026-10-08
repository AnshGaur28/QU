#include "qu/persistence/TaskStore.h"
#include "qu/queue/Queue.h"
#include "qu/queue/QueueConfig.h"
#include "qu/tasks/Task.h"
#include "qu/util/Uuid.h"

#include <chrono>
#include <cstdio>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

namespace {

constexpr const char* kWorker = "worker-1";

qu::Task makeTask(const std::string& id) {
    qu::Task task;
    task.id = id;
    task.queue_id = "test-queue";
    task.dedupe_id = id;
    task.group_id = "test-group";
    return task;
}

qu::Task makeGroupedTask(
    const std::string& id,
    const std::string& groupId,
    const std::string& dedupeId = ""
) {
    qu::Task task;
    task.id = id;
    task.queue_id = "test-queue";
    task.dedupe_id = dedupeId.empty() ? id : dedupeId;
    task.group_id = groupId;
    return task;
}

void expect(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("TEST FAILED: " + message);
    }
}

void testPersistQueueIdentityRoundTrip(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);

    qu::Task task;
    task.id = qu::generateUuid();
    task.queue_id = "orders";
    task.dedupe_id = "order-123-created";
    task.group_id = "customer-42";
    task.state = qu::TaskState::PENDING;
    task.created_at = std::chrono::system_clock::now();

    store.save(task);

    auto loaded = store.findById(task.id);
    expect(loaded.has_value(), "persist: task found after save");
    expect(loaded->queue_id == "orders", "persist: queue_id round-trips");
    expect(loaded->dedupe_id == "order-123-created", "persist: dedupe_id round-trips");
    expect(
        loaded->group_id.has_value() && *loaded->group_id == "customer-42",
        "persist: group_id round-trips"
    );
    expect(loaded->state == qu::TaskState::PENDING, "persist: state round-trips");

    qu::Task noGroup = task;
    noGroup.id = qu::generateUuid();
    noGroup.dedupe_id = "order-123-updated";
    noGroup.group_id = std::nullopt;
    store.save(noGroup);

    auto loadedNoGroup = store.findById(noGroup.id);
    expect(loadedNoGroup.has_value(), "persist: null group task found");
    expect(!loadedNoGroup->group_id.has_value(), "persist: null group_id stays nullopt");

    bool duplicateRejected = false;
    try {
        qu::Task dup = task;
        dup.id = qu::generateUuid();
        store.save(dup);
    } catch (const std::runtime_error&) {
        duplicateRejected = true;
    }
    expect(duplicateRejected, "persist: UNIQUE(queue_id, dedupe_id) rejects duplicate");

    std::cout << "PASS: queue_id/dedupe_id/group_id persistence round-trip\n";
}

qu::QueueConfig fifoConfig() {
    qu::QueueConfig config;
    config.ordering = qu::Ordering::FIFO;
    config.prefetchSize = 100;
    config.prefetchLowWaterMark = 25;
    config.maintenanceInterval = std::chrono::milliseconds(100);
    return config;
}

void testFifoReceiveOrder(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    // Same group: only the head is receivable until ACK.
    queue.enqueue(makeTask("A"));
    queue.enqueue(makeTask("B"));
    queue.enqueue(makeTask("C"));

    auto a = queue.receive(kWorker);
    expect(a.has_value() && a->id == "A", "FIFO: first receive should be A");
    expect(a->state == qu::TaskState::RUNNING, "FIFO: A should be RUNNING");
    expect(a->attempt_id.has_value(), "FIFO: A should have attempt_id");
    expect(a->claimed_by == std::string(kWorker), "FIFO: A claimed_by worker");
    expect(a->lease_until.has_value(), "FIFO: A has lease_until");
    expect(a->sequence.has_value() && a->sequence.value() == 1, "FIFO: A sequence 1");
    expect(!a->reservation_id.has_value(), "FIFO: reservation cleared after claim");
    expect(!queue.receive(kWorker).has_value(), "FIFO: B blocked while A RUNNING");

    queue.ack(a->id, *a->attempt_id);

    auto b = queue.receive(kWorker);
    expect(b.has_value() && b->id == "B", "FIFO: second receive should be B");
    expect(b->sequence.has_value() && b->sequence.value() == 2, "FIFO: B sequence 2");
    queue.ack(b->id, *b->attempt_id);

    auto c = queue.receive(kWorker);
    expect(c.has_value() && c->id == "C", "FIFO: third receive should be C");
    expect(c->sequence.has_value() && c->sequence.value() == 3, "FIFO: C sequence 3");

    std::cout << "PASS: FIFO receive order (group head + ack)\n";
}

void testRestartRecovery(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    {
        qu::TaskStore store(dbPath);
        auto config = fifoConfig();
        config.reservationTimeout = std::chrono::seconds(1);
        config.enableMaintenanceThread = false;
        qu::Queue queue(config, store);
        // Different groups → all three heads can be RESERVED concurrently.
        queue.enqueue(makeGroupedTask("A", "g1"));
        queue.enqueue(makeGroupedTask("B", "g2"));
        queue.enqueue(makeGroupedTask("C", "g3"));
        // Leave A,B,C RESERVED by this dying instance.
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    auto a = queue.receive(kWorker);
    auto b = queue.receive(kWorker);
    auto c = queue.receive(kWorker);

    expect(a.has_value() && a->id == "A", "recover: first should be A");
    expect(b.has_value() && b->id == "B", "recover: second should be B");
    expect(c.has_value() && c->id == "C", "recover: third should be C");

    std::cout << "PASS: restart recovery preserves FIFO\n";
}

void testCapacityLimit(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.maxQueueSize = 2;
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    queue.enqueue(makeTask("A"));
    queue.enqueue(makeTask("B"));

    bool rejected = false;
    try {
        queue.enqueue(makeTask("C"));
    } catch (const std::runtime_error&) {
        rejected = true;
    }

    expect(rejected, "capacity: third enqueue should throw");
    expect(store.countQueued() == 2, "capacity: queued (PENDING+RESERVED) stays 2");

    std::cout << "PASS: capacity limit rejects third enqueue\n";
}

void testReceiveMarksRunningAndSkipsOnRestart(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    {
        qu::TaskStore store(dbPath);
        auto config = fifoConfig();
        config.reservationTimeout = std::chrono::seconds(1);
        config.enableMaintenanceThread = false;
        qu::Queue queue(config, store);
        // Separate groups so B can stay RESERVED while A is RUNNING.
        queue.enqueue(makeGroupedTask("A", "g1"));
        queue.enqueue(makeGroupedTask("B", "g2"));

        auto a = queue.receive(kWorker);
        expect(a.has_value() && a->id == "A", "receive: got A");
        expect(a->state == qu::TaskState::RUNNING, "receive: A is RUNNING");

        auto persisted = store.findById("A");
        expect(
            persisted.has_value() && persisted->state == qu::TaskState::RUNNING,
            "receive: DB state is RUNNING"
        );
        // B remains RESERVED by this instance until reservation timeout.
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    auto next = queue.receive(kWorker);
    expect(next.has_value() && next->id == "B", "restart: only B recovered");
    expect(!queue.receive(kWorker).has_value(), "restart: RUNNING A not recovered");

    std::cout << "PASS: receive RESERVED->RUNNING; RUNNING not recovered\n";
}

void testDuplicateIdRejected(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    queue.enqueue(makeTask("A"));

    bool rejected = false;
    try {
        queue.enqueue(makeTask("A"));
    } catch (const std::runtime_error&) {
        rejected = true;
    }

    expect(rejected, "duplicate id should be rejected");
    expect(store.countQueued() == 1, "duplicate id: only one queued row");

    // Same dedupe_id, different task id → enqueue dedupe path.
    bool dedupeRejected = false;
    try {
        queue.enqueue(makeGroupedTask("A2", "test-group", "A"));
    } catch (const std::runtime_error&) {
        dedupeRejected = true;
    }
    expect(dedupeRejected, "duplicate dedupe_id should be rejected");
    expect(store.countQueued() == 1, "dedupe: still one queued row");

    std::cout << "PASS: duplicate task id / dedupe_id rejected\n";
}

void testEnqueueDoesNotBufferPending(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.prefetchSize = 1;
    config.prefetchLowWaterMark = 0;
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    // Separate groups so both are eligible; prefetch still limits buffer to 1.
    queue.enqueue(makeGroupedTask("A", "g1"));
    queue.enqueue(makeGroupedTask("B", "g2"));

    expect(store.countQueued() == 2, "buffer: both tasks queued in DB");
    expect(queue.reservedBufferSize() == 1, "buffer: only one RESERVED locally");
    auto first = queue.receive(kWorker);
    expect(first.has_value() && first->id == "A", "buffer: first claimed is A");
    auto second = queue.receive(kWorker);
    expect(second.has_value() && second->id == "B", "buffer: second claimed is B after refill");

    std::cout << "PASS: enqueue keeps PENDING durable; buffer is reserved-only\n";
}

void testStaleReservationDiscarded(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.reservationTimeout = std::chrono::seconds(1);
    config.prefetchLowWaterMark = 25;
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    queue.enqueue(makeGroupedTask("B", "g2"));

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    // Local buffer may hold expired reservations; receive should release + refill + claim.
    auto first = queue.receive(kWorker);
    auto second = queue.receive(kWorker);
    expect(first.has_value() && second.has_value(), "expiry: both tasks eventually claimed");
    expect(first->id == "A" && second->id == "B", "expiry: FIFO restored after release+refill");

    std::cout << "PASS: expired local reservations discarded safely\n";
}

void waitUntil(const std::function<bool()>& predicate, const std::string& message) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    throw std::runtime_error("TEST FAILED (timeout): " + message);
}

void testMaintenanceReapsExpiredWithoutReceive(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.reservationTimeout = std::chrono::seconds(1);
    config.maintenanceInterval = std::chrono::milliseconds(100);
    config.enableMaintenanceThread = true;
    config.enableMaintenanceRefill = false; // isolate reaper from prefetch
    qu::Queue queue(config, store);

    // Two group heads so both start RESERVED and can expire together.
    queue.enqueue(makeGroupedTask("A", "g1"));
    queue.enqueue(makeGroupedTask("B", "g2"));

    expect(store.findById("A")->state == qu::TaskState::RESERVED, "maint-reap: A starts RESERVED");
    expect(store.findById("B")->state == qu::TaskState::RESERVED, "maint-reap: B starts RESERVED");

    // No receive — only the background reaper should return rows to PENDING.
    waitUntil(
        [&] {
            auto a = store.findById("A");
            auto b = store.findById("B");
            return a && b && a->state == qu::TaskState::PENDING &&
                   b->state == qu::TaskState::PENDING;
        },
        "maint-reap: expired RESERVED become PENDING without receive"
    );

    expect(queue.reservedBufferSize() == 0, "maint-reap: local buffer cleared");

    std::cout << "PASS: maintenance reaps expired reservations without receive\n";
}

void testMaintenanceRefillsAfterExpiry(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.reservationTimeout = std::chrono::seconds(1);
    config.maintenanceInterval = std::chrono::milliseconds(100);
    config.prefetchSize = 2;
    config.prefetchLowWaterMark = 2; // always try to keep buffer full
    config.enableMaintenanceThread = true;
    config.enableMaintenanceRefill = true;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    queue.enqueue(makeGroupedTask("B", "g2"));

    const auto initialA = store.findById("A");
    expect(
        initialA.has_value() && initialA->reservation_id.has_value(), "maint-refill: A reserved"
    );
    const std::string oldReservationId = *initialA->reservation_id;

    // Same maintenance tick reaps then refills, so we may never observe PENDING.
    // A new reservation_id proves expiry cleanup + background prefetch ran.
    waitUntil(
        [&] {
            auto a = store.findById("A");
            auto b = store.findById("B");
            return a && b && a->state == qu::TaskState::RESERVED &&
                   b->state == qu::TaskState::RESERVED && a->reservation_id.has_value() &&
                   *a->reservation_id != oldReservationId && queue.reservedBufferSize() == 2;
        },
        "maint-refill: background prefetch re-reserves with new reservation ids"
    );

    auto first = queue.receive(kWorker);
    auto second = queue.receive(kWorker);
    expect(
        first.has_value() && second.has_value(), "maint-refill: can claim after background refill"
    );
    expect(first->id == "A" && second->id == "B", "maint-refill: FIFO preserved");

    std::cout << "PASS: maintenance refills buffer after reservation expiry\n";
}

void testFifoAckUnblocksGroup(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    queue.enqueue(makeGroupedTask("B", "g1"));
    queue.enqueue(makeGroupedTask("X", "g2"));

    auto a = queue.receive(kWorker);
    expect(a.has_value() && a->id == "A", "ack-fifo: first is A");
    expect(a->attempt_id.has_value(), "ack-fifo: A has attempt_id");

    auto x = queue.receive(kWorker);
    expect(x.has_value() && x->id == "X", "ack-fifo: X from other group receivable");

    auto blocked = queue.receive(kWorker);
    expect(!blocked.has_value(), "ack-fifo: B blocked while A RUNNING");

    queue.ack(a->id, *a->attempt_id);

    auto persistedA = store.findById("A");
    expect(
        persistedA.has_value() && persistedA->state == qu::TaskState::SUCCESS,
        "ack-fifo: A is SUCCESS"
    );

    auto b = queue.receive(kWorker);
    expect(b.has_value() && b->id == "B", "ack-fifo: B after A ack");

    queue.ack(b->id, *b->attempt_id);
    queue.ack(x->id, *x->attempt_id);

    std::cout << "PASS: FIFO ack unblocks group; cross-group concurrent\n";
}

void testAckIdempotent(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));

    auto a = queue.receive(kWorker);
    expect(a.has_value(), "idempotent: received A");

    queue.ack(a->id, *a->attempt_id);
    queue.ack(a->id, *a->attempt_id); // ALREADY_SUCCESS — must not throw

    auto persisted = store.findById("A");
    expect(
        persisted.has_value() && persisted->state == qu::TaskState::SUCCESS,
        "idempotent: still SUCCESS"
    );

    bool rejected = false;
    try {
        queue.ack("missing-task", "any-attempt");
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    expect(rejected, "idempotent: missing task ack rejected");

    std::cout << "PASS: duplicate ack is idempotent\n";
}

void testFailRetriesSameGroupHead(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.enableMaintenanceThread = false;
    config.maxRetries = 3;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    queue.enqueue(makeGroupedTask("B", "g1"));

    auto first = queue.receive(kWorker);
    expect(first.has_value() && first->id == "A", "fail-retry: first receive is A");
    expect(first->attempt_id.has_value(), "fail-retry: A has attempt_id");

    queue.fail(first->id, *first->attempt_id, "boom");

    auto persisted = store.findById("A");
    expect(
        persisted.has_value() &&
            persisted->state == qu::TaskState::RESERVED, // reserved immediately after fail as queue
                                                         // reached prefetch low-water mark
        "fail-retry: A is reserved again for redelivery"
    );
    expect(persisted->retry_count == 1, "fail-retry: retry_count is 1");
    expect(
        persisted->failure_reason.has_value() && *persisted->failure_reason == "boom",
        "fail-retry: reason stored"
    );

    auto second = queue.receive(kWorker);
    expect(second.has_value() && second->id == "A", "fail-retry: A is redelivered, not B");
    expect(
        second->attempt_id.has_value() && *second->attempt_id != *first->attempt_id,
        "fail-retry: new attempt_id"
    );

    queue.ack(second->id, *second->attempt_id);

    auto b = queue.receive(kWorker);
    expect(b.has_value() && b->id == "B", "fail-retry: B after A succeeds");

    std::cout << "PASS: fail retries the same group head\n";
}

void testLeaseExpiryReturnsToPending(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.visibilityTimeout = std::chrono::seconds(1);
    config.maxExecutionTime = std::chrono::seconds(30);
    config.maintenanceInterval = std::chrono::milliseconds(100);
    config.enableMaintenanceThread = true;
    config.enableMaintenanceRefill = false;
    config.maxRetries = 3;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    auto claimed = queue.receive(kWorker);
    expect(claimed.has_value() && claimed->attempt_id.has_value(), "lease-reap: claimed A");

    waitUntil(
        [&] {
            auto task = store.findById("A");
            return task && task->state == qu::TaskState::PENDING && task->retry_count == 1 &&
                   !task->attempt_id.has_value() && task->failure_reason.has_value() &&
                   *task->failure_reason == "lease expired";
        },
        "lease-reap: expired RUNNING returns to PENDING"
    );

    auto again = queue.receive(kWorker);
    expect(again.has_value() && again->id == "A", "lease-reap: A is redelivered");
    expect(
        again->attempt_id.has_value() && *again->attempt_id != *claimed->attempt_id,
        "lease-reap: new attempt"
    );

    std::cout << "PASS: expired lease returns task to PENDING\n";
}

void testLeaseExpiryMovesToDlq(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.visibilityTimeout = std::chrono::seconds(1);
    config.maxExecutionTime = std::chrono::seconds(30);
    config.maintenanceInterval = std::chrono::milliseconds(100);
    config.enableMaintenanceThread = true;
    config.enableMaintenanceRefill = false;
    config.maxRetries = 1;
    config.enableDLQ = true;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    auto claimed = queue.receive(kWorker);
    expect(claimed.has_value(), "lease-dlq: claimed A");

    waitUntil(
        [&] {
            auto task = store.findById("A");
            return task && task->state == qu::TaskState::DLQ && task->retry_count == 1;
        },
        "lease-dlq: exhausted lease moves to DLQ"
    );
    expect(!queue.receive(kWorker).has_value(), "lease-dlq: DLQ task is not redelivered");

    std::cout << "PASS: exhausted lease moves task to DLQ\n";
}

void testExecutionDeadlineReapedWhileLeaseRemains(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.visibilityTimeout = std::chrono::seconds(30);
    config.maxExecutionTime = std::chrono::seconds(1);
    config.maintenanceInterval = std::chrono::milliseconds(100);
    config.enableMaintenanceThread = true;
    config.enableMaintenanceRefill = false;
    config.maxRetries = 3;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    auto claimed = queue.receive(kWorker);
    expect(claimed.has_value() && claimed->lease_until.has_value(), "deadline-reap: claimed A");

    waitUntil(
        [&] {
            auto task = store.findById("A");
            return task && task->state == qu::TaskState::PENDING && task->retry_count == 1 &&
                   task->failure_reason.has_value() &&
                   *task->failure_reason == "execution deadline exceeded";
        },
        "deadline-reap: execution_deadline releases a live lease"
    );

    std::cout << "PASS: execution deadline releases a task whose lease is still ahead\n";
}

void testHeartbeatExtendsLease(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.visibilityTimeout = std::chrono::seconds(30);
    config.maxExecutionTime = std::chrono::seconds(120);
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    auto claimed = queue.receive(kWorker);
    expect(claimed.has_value() && claimed->lease_until.has_value(), "heartbeat: claimed A");

    queue.heartbeat(claimed->id, *claimed->attempt_id, std::chrono::seconds(45));

    auto persisted = store.findById("A");
    expect(
        persisted.has_value() && persisted->state == qu::TaskState::RUNNING,
        "heartbeat: still RUNNING"
    );
    expect(persisted->attempt_id == claimed->attempt_id, "heartbeat: same attempt");
    expect(
        persisted->lease_until.has_value() && *persisted->lease_until > *claimed->lease_until,
        "heartbeat: lease moved forward"
    );

    std::cout << "PASS: heartbeat extends lease_until\n";
}

void testHeartbeatRejectedAfterExpiry(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    auto config = fifoConfig();
    config.visibilityTimeout = std::chrono::seconds(1);
    config.maxExecutionTime = std::chrono::seconds(30);
    config.enableMaintenanceThread = false;
    qu::Queue queue(config, store);

    queue.enqueue(makeGroupedTask("A", "g1"));
    auto claimed = queue.receive(kWorker);
    expect(claimed.has_value() && claimed->attempt_id.has_value(), "heartbeat-expire: claimed A");

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    bool rejected = false;
    try {
        queue.heartbeat(claimed->id, *claimed->attempt_id, std::chrono::seconds(30));
    } catch (const std::runtime_error&) {
        rejected = true;
    }
    expect(rejected, "heartbeat-expire: late heartbeat rejected");

    auto persisted = store.findById("A");
    expect(
        persisted.has_value() && persisted->state == qu::TaskState::RUNNING &&
            persisted->attempt_id == claimed->attempt_id,
        "heartbeat-expire: row unchanged while reaper is off"
    );

    std::cout << "PASS: heartbeat after lease expiry is rejected\n";
}

} // namespace

int main() {
    const std::string dbPath = "data/qu_test.db";

    try {
        testPersistQueueIdentityRoundTrip(dbPath);
        testFifoReceiveOrder(dbPath);
        testRestartRecovery(dbPath);
        testCapacityLimit(dbPath);
        testReceiveMarksRunningAndSkipsOnRestart(dbPath);
        testDuplicateIdRejected(dbPath);
        testEnqueueDoesNotBufferPending(dbPath);
        testStaleReservationDiscarded(dbPath);
        testMaintenanceReapsExpiredWithoutReceive(dbPath);
        testMaintenanceRefillsAfterExpiry(dbPath);
        testFifoAckUnblocksGroup(dbPath);
        testAckIdempotent(dbPath);
        testFailRetriesSameGroupHead(dbPath);
        testLeaseExpiryReturnsToPending(dbPath);
        testLeaseExpiryMovesToDlq(dbPath);
        testExecutionDeadlineReapedWhileLeaseRemains(dbPath);
        testHeartbeatExtendsLease(dbPath);
        testHeartbeatRejectedAfterExpiry(dbPath);
        std::cout << "All core queue tests passed\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << ex.what() << '\n';
        return 1;
    }
}
