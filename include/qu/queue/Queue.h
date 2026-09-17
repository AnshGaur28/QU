#pragma once

#include <deque>
#include <optional>

#include "qu/persistence/TaskStore.h"
#include "qu/queue/QueueConfig.h"
#include "qu/tasks/Task.h"

namespace qu {

class Queue {
public:
    Queue(
        const QueueConfig& config,
        TaskStore& taskStore
    );

    void enqueue(Task task);

    std::optional<Task> receive();

private:
    QueueConfig config;

    std::deque<Task> pendingTasks;

    TaskStore& taskStore;

    void recover();
};

}
