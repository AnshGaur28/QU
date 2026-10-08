#pragma once

#include "qu/persistence/TaskStore.h"
#include "qu/queue/QueueConfig.h"
#include "qu/tasks/Task.h"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

namespace qu {

class Queue {
public:
    Queue(const QueueConfig& config, TaskStore& taskStore);
    ~Queue();

    Queue(const Queue&) = delete;
    Queue& operator=(const Queue&) = delete;

    void enqueue(Task task);

    std::optional<Task> receive(const std::string& workerId);

    void ack(const std::string& taskId, const std::string& attemptId);

    void fail(const std::string& taskId, const std::string& attemptId, const std::string& reason);

    void heartbeat(const std::string& taskId, const std::string& attemptId);

    void heartbeat(
        const std::string& taskId,
        const std::string& attemptId,
        std::chrono::seconds extension
    );

    // Visible for tests / metrics.
    std::size_t reservedBufferSize() const;

private:
    QueueConfig config;
    std::deque<Task> pendingTasks; // RESERVED tasks only
    TaskStore& taskStore;
    std::string instanceId;

    mutable std::mutex mutex_; // protects pendingTasks and stop_ ie. in-memory state
    std::condition_variable
        cv_; // wakes up maintenance thread and also also helps stop it on shutdown
    std::atomic<bool> stop_{false};
    std::thread maintenanceThread_; // actually thread that runs the maintenanceLoop() function

    void recover();
    void refill();                         // requires mutex_
    void checkAndRefill();                 // requires mutex_
    void removeExpiredLocalReservations(); // requires mutex_
    void runMaintenanceOnce();             // requires mutex_
    void maintenanceLoop();
    void startMaintenanceThread();
    void stopMaintenanceThread();
};

} // namespace qu
