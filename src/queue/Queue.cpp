#include "qu/queue/Queue.h"

#include "qu/util/Uuid.h"

#include <chrono>
#include <stdexcept>
#include <utility>

namespace qu {

Queue::Queue(const QueueConfig& config, TaskStore& taskStore)
    : config(config), taskStore(taskStore), instanceId(generateUuid()) {
    recover();
}

void Queue::enqueue(Task task) {
    if (task.id.empty()) {
        task.id = generateUuid();
    }

    task.state = TaskState::PENDING;
    task.started_at = std::nullopt;
    task.finished_at = std::nullopt;
    task.reservation_id = std::nullopt;
    task.reserved_by = std::nullopt;
    task.reservation_until = std::nullopt;
    task.attempt_id = std::nullopt;
    task.claimed_by = std::nullopt;
    task.lease_until = std::nullopt;
    task.execution_deadline = std::nullopt;

    if (task.created_at.time_since_epoch().count() == 0) {
        task.created_at = std::chrono::system_clock::now();
    }

    // Durable PENDING write only — local buffer holds RESERVED tasks via refill.
    taskStore.enqueueIfCapacity(task, config.maxQueueSize, config.ordering);
    checkAndRefill();
}

std::optional<Task> Queue::receive(const std::string& workerId) {
    // Bound retries so a logic bug cannot spin forever.
    while (true) {
        removeExpiredLocalReservations();
        checkAndRefill();

        if (pendingTasks.empty()) {
            return std::nullopt;
        }

        Task task = std::move(pendingTasks.front());
        pendingTasks.pop_front();

        if (!task.reservation_id.has_value()) {
            continue;
        }

        auto claimed = taskStore.claimReserved(
            task.id,
            *task.reservation_id,
            instanceId,
            workerId,
            config.visibilityTimeout,
            config.maxExecutionTime
        );

        if (claimed.has_value()) {
            return claimed;
        }
    }
}

void Queue::recover() {
    taskStore.releaseExpiredReservations();
    pendingTasks.clear();
    refill();
}

void Queue::checkAndRefill() {
    if (pendingTasks.size() <= config.prefetchLowWaterMark) {
        refill();
    }
}

void Queue::refill() {
    if (pendingTasks.size() >= config.prefetchSize) {
        return;
    }

    const std::size_t available = config.prefetchSize - pendingTasks.size();
    auto result =
        taskStore.reserveBatch(available, config.ordering, instanceId, config.reservationTimeout);

    for (auto& task : result.tasks) {
        pendingTasks.push_back(std::move(task));
    }
}

void Queue::removeExpiredLocalReservations() {
    const auto now = std::chrono::system_clock::now();
    std::deque<Task> kept;

    for (auto& task : pendingTasks) {
        if (task.reservation_until.has_value() && *task.reservation_until > now) {
            kept.push_back(std::move(task));
        }
    }

    pendingTasks = std::move(kept);
    // DB remains authoritative; releaseExpiredReservations makes expired rows PENDING again.
    taskStore.releaseExpiredReservations();
}

} // namespace qu
