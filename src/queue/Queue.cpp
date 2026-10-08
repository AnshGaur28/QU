#include "qu/queue/Queue.h"

#include "qu/util/Uuid.h"

#include <chrono>
#include <stdexcept>
#include <utility>

namespace qu {

Queue::Queue(const QueueConfig& config, TaskStore& taskStore)
    : config(config), taskStore(taskStore), instanceId(generateUuid()) {
    recover();
    startMaintenanceThread();
}

Queue::~Queue() {
    stopMaintenanceThread();
}

void Queue::startMaintenanceThread() {
    if (!config.enableMaintenanceThread) {
        return;
    }

    stop_ = false;
    maintenanceThread_ = std::thread([this] { maintenanceLoop(); });
}

void Queue::stopMaintenanceThread() {
    if (!maintenanceThread_.joinable()) {
        return;
    }

    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_ = true;
    }
    cv_.notify_all();
    maintenanceThread_.join(
    ); // "Wait until this thread has finished and then destroy the Queue object."
}

void Queue::maintenanceLoop() {
    while (true) {
        {
            std::unique_lock<std::mutex> lock(mutex_
            ); // unique_lock allows condition_variable::wait() to temporarily
            // release mutex_ while waiting, then reacquire it before returning.
            cv_.wait_for(lock, config.maintenanceInterval, [this] { return stop_.load(); });
            if (stop_) {
                return;
            }

            try {
                runMaintenanceOnce();
            } catch (...) {
                // Keep the maintainer alive; next tick retries.
            }
        }
    }
}

void Queue::runMaintenanceOnce() {
    removeExpiredLocalReservations();
    taskStore.releaseExpiredLeases(config.maxRetries, config.enableDLQ);
    if (config.enableMaintenanceRefill) {
        checkAndRefill();
    }
}

std::size_t Queue::reservedBufferSize() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return pendingTasks.size();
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
    // check fields required by the queue configuration before saving to the store
    if (task.queue_id.empty()) {
        throw std::runtime_error("queue_id is required");
    }
    if (task.dedupe_id.empty()) {
        throw std::runtime_error("dedupe_id is required");
    }
    if (config.ordering == Ordering::FIFO && !task.group_id.has_value()) {
        throw std::runtime_error("FIFO requires group_id");
    }
    if (config.ordering == Ordering::NONE) {
        task.group_id = std::nullopt; // optional: ignore producer group
    }

    std::lock_guard<std::mutex> lock(mutex_);
    taskStore.enqueueIfCapacity(task, config.maxQueueSize, config.ordering);
    checkAndRefill();
}

std::optional<Task> Queue::receive(const std::string& workerId) {
    constexpr int kMaxClaimAttempts = 10000;

    for (int attempt = 0; attempt < kMaxClaimAttempts; ++attempt) {
        Task task;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            removeExpiredLocalReservations();
            checkAndRefill();

            if (pendingTasks.empty()) {
                return std::nullopt;
            }

            task = std::move(pendingTasks.front());
            pendingTasks.pop_front();
        }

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
        // Stale reservation discarded from local buffer; try next.
    }

    throw std::runtime_error("receive() exceeded claim attempts — possible reservation loop");
}

void Queue::ack(const std::string& taskId, const std::string& attemptId) {
    if (taskId.empty() || attemptId.empty()) {
        throw std::runtime_error("ack requires taskId and attemptId");
    }

    std::lock_guard<std::mutex> lock(mutex_);

    const TaskStore::AckStatus status = taskStore.ack(taskId, attemptId);
    if (status == TaskStore::AckStatus::REJECTED) {
        throw std::runtime_error("ack rejected for task: " + taskId);
    }

    // On first SUCCESS, a new group head may become eligible. Pull into remaining
    // prefetch capacity without waiting for the low-water mark.
    if (status == TaskStore::AckStatus::ACKED) {
        checkAndRefill();
    }
}

void Queue::fail(
    const std::string& taskId,
    const std::string& attemptId,
    const std::string& reason
) {
    if (taskId.empty() || attemptId.empty()) {
        throw std::runtime_error("fail requires taskId and attemptId");
    }

    std::lock_guard<std::mutex> lock(mutex_);

    const TaskStore::FailStatus status =
        taskStore.failAttempt(taskId, attemptId, reason, config.maxRetries, config.enableDLQ);
    if (status == TaskStore::FailStatus::REJECTED) {
        throw std::runtime_error("fail rejected for task: " + taskId);
    }

    // Retry returns the head to PENDING. DLQ/FAILED frees the next group message.
    checkAndRefill();
}

void Queue::heartbeat(const std::string& taskId, const std::string& attemptId) {
    heartbeat(taskId, attemptId, config.visibilityTimeout);
}

void Queue::heartbeat(
    const std::string& taskId,
    const std::string& attemptId,
    std::chrono::seconds extension
) {
    if (taskId.empty() || attemptId.empty()) {
        throw std::runtime_error("heartbeat requires taskId and attemptId");
    }
    if (extension <= std::chrono::seconds::zero()) {
        throw std::runtime_error("heartbeat extension must be positive");
    }

    std::lock_guard<std::mutex> lock(mutex_);

    const TaskStore::HeartbeatStatus status = taskStore.heartbeat(taskId, attemptId, extension);
    if (status == TaskStore::HeartbeatStatus::REJECTED) {
        throw std::runtime_error("heartbeat rejected for task: " + taskId);
    }
}

void Queue::recover() {
    std::lock_guard<std::mutex> lock(mutex_);
    taskStore.releaseExpiredReservations();
    taskStore.releaseExpiredLeases(config.maxRetries, config.enableDLQ);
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
    taskStore.releaseExpiredReservations();
}

} // namespace qu
