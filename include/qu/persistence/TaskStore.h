#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <vector>

#include <sqlite3.h>

#include "qu/queue/Ordering.h"
#include "qu/tasks/Task.h"

namespace qu {

class TaskStore {
public:
    explicit TaskStore(const std::string& dbPath);

    ~TaskStore();

    void save(const Task& task);

    void update(const Task& task);

    void remove(const Task& task);

    std::optional<Task> findById(
        const std::string& id
    ) const;

    std::size_t countPending() const;

    std::vector<Task> findPending(
        Ordering ordering
    ) const;

    void enqueueIfCapacity(
        Task& task,
        std::size_t maxQueueSize,
        Ordering ordering
    );

private:
    sqlite3* db = nullptr;

    void createTables();
};

}
