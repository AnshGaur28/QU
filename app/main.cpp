#include <cstdio>
#include <iostream>
#include <stdexcept>
#include <string>

#include "qu/persistence/TaskStore.h"
#include "qu/queue/Queue.h"
#include "qu/queue/QueueConfig.h"
#include "qu/tasks/Task.h"

namespace {

qu::Task makeTask(const std::string& id) {
    qu::Task task;
    task.id = id;
    return task;
}

void expect(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error("TEST FAILED: " + message);
    }
}

void testFifoReceiveOrder(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    qu::QueueConfig config;
    config.ordering = qu::Ordering::FIFO;
    qu::Queue queue(config, store);

    queue.enqueue(makeTask("A"));
    queue.enqueue(makeTask("B"));
    queue.enqueue(makeTask("C"));

    auto a = queue.receive();
    auto b = queue.receive();
    auto c = queue.receive();

    expect(a.has_value() && a->id == "A", "FIFO: first receive should be A");
    expect(b.has_value() && b->id == "B", "FIFO: second receive should be B");
    expect(c.has_value() && c->id == "C", "FIFO: third receive should be C");
    expect(a->sequence.has_value() && a->sequence.value() == 1, "FIFO: A sequence 1");
    expect(b->sequence.has_value() && b->sequence.value() == 2, "FIFO: B sequence 2");
    expect(c->sequence.has_value() && c->sequence.value() == 3, "FIFO: C sequence 3");

    std::cout << "PASS: FIFO receive order\n";
}

void testRestartRecovery(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    {
        qu::TaskStore store(dbPath);
        qu::QueueConfig config;
        config.ordering = qu::Ordering::FIFO;
        qu::Queue queue(config, store);
        queue.enqueue(makeTask("A"));
        queue.enqueue(makeTask("B"));
        queue.enqueue(makeTask("C"));
    }

    qu::TaskStore store(dbPath);
    qu::QueueConfig config;
    config.ordering = qu::Ordering::FIFO;
    qu::Queue queue(config, store);

    auto a = queue.receive();
    auto b = queue.receive();
    auto c = queue.receive();

    expect(a.has_value() && a->id == "A", "recover: first should be A");
    expect(b.has_value() && b->id == "B", "recover: second should be B");
    expect(c.has_value() && c->id == "C", "recover: third should be C");

    std::cout << "PASS: restart recovery preserves FIFO\n";
}

void testCapacityLimit(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    qu::QueueConfig config;
    config.maxQueueSize = 2;
    config.ordering = qu::Ordering::FIFO;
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
    expect(store.countPending() == 2, "capacity: pending count should stay 2");

    std::cout << "PASS: capacity limit rejects third enqueue\n";
}

void testReceiveMarksRunningAndSkipsOnRestart(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    {
        qu::TaskStore store(dbPath);
        qu::QueueConfig config;
        qu::Queue queue(config, store);
        queue.enqueue(makeTask("A"));
        queue.enqueue(makeTask("B"));

        auto a = queue.receive();
        expect(a.has_value() && a->id == "A", "receive: got A");
        expect(a->state == qu::TaskState::RUNNING, "receive: A is RUNNING");

        auto persisted = store.findById("A");
        expect(
            persisted.has_value() &&
                persisted->state == qu::TaskState::RUNNING,
            "receive: DB state is RUNNING"
        );
    }

    qu::TaskStore store(dbPath);
    qu::QueueConfig config;
    qu::Queue queue(config, store);

    auto next = queue.receive();
    expect(next.has_value() && next->id == "B", "restart: only PENDING B recovered");
    expect(!queue.receive().has_value(), "restart: RUNNING A not recovered");

    std::cout << "PASS: receive PENDING->RUNNING; RUNNING not recovered\n";
}

void testDuplicateIdRejected(const std::string& dbPath) {
    std::remove(dbPath.c_str());

    qu::TaskStore store(dbPath);
    qu::QueueConfig config;
    qu::Queue queue(config, store);

    queue.enqueue(makeTask("A"));

    bool rejected = false;
    try {
        queue.enqueue(makeTask("A"));
    } catch (const std::runtime_error&) {
        rejected = true;
    }

    expect(rejected, "duplicate id should be rejected");
    expect(store.countPending() == 1, "duplicate id: only one pending row");

    std::cout << "PASS: duplicate task id rejected\n";
}

} // namespace

int main() {
    const std::string dbPath = "data/qu_test.db";

    try {
        testFifoReceiveOrder(dbPath);
        testRestartRecovery(dbPath);
        testCapacityLimit(dbPath);
        testReceiveMarksRunningAndSkipsOnRestart(dbPath);
        testDuplicateIdRejected(dbPath);
        std::cout << "All core queue tests passed\n";
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << ex.what() << '\n';
        return 1;
    }
}
