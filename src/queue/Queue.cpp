#include "qu/queue/Queue.h"

#include <chrono>
#include <utility>
#include <vector>

namespace qu {

Queue::Queue(
    const QueueConfig& config,
    TaskStore& taskStore
)
    : config(config),
      taskStore(taskStore) {
    recover();
}

void Queue::enqueue(Task task) {
    task.state = TaskState::PENDING;
    task.started_at = std::nullopt;
    task.finished_at = std::nullopt;

    if (task.created_at.time_since_epoch().count() == 0) {
        task.created_at = std::chrono::system_clock::now();
    }

    // Durable write first; only touch the in-memory deque after it succeeds.
    taskStore.enqueueIfCapacity(
        task,
        config.maxQueueSize,
        config.ordering
    );

    pendingTasks.push_back(std::move(task));
}

std::optional<Task> Queue::receive() {
    if (pendingTasks.empty()) {
        return std::nullopt;
    }

    Task task = pendingTasks.front();

    task.state = TaskState::RUNNING;
    task.started_at = std::chrono::system_clock::now();
    task.finished_at = std::nullopt;

    // Persist RUNNING before popping so a failed update leaves the deque intact.
    taskStore.update(task);

    pendingTasks.pop_front();

    return task;
}

void Queue::recover() {
    std::vector<Task> tasks =
        taskStore.findPending(config.ordering);

    for (Task& task : tasks) {
        pendingTasks.push_back(std::move(task));
    }
}

}
