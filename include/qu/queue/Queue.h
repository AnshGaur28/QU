#pragma once

#include "qu/persistence/TaskStore.h"
#include "qu/queue/QueueConfig.h"
#include "qu/tasks/Task.h"

#include <deque>
#include <optional>
#include <string>

namespace qu {

class Queue {
public:
    Queue(const QueueConfig& config, TaskStore& taskStore);

    void enqueue(Task task);

    std::optional<Task> receive(const std::string& workerId);

private:
    QueueConfig config;
    std::deque<Task> pendingTasks; // RESERVED tasks only
    TaskStore& taskStore;
    std::string instanceId;

    void recover();
    void refill();
    void checkAndRefill();
    void removeExpiredLocalReservations();
};

} // namespace qu
