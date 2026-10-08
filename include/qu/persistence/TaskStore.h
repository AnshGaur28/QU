#pragma once

#include "qu/queue/Ordering.h"
#include "qu/tasks/Task.h"

#include <chrono>
#include <cstddef>
#include <mutex>
#include <optional>
#include <sqlite3.h>
#include <string>
#include <vector>

namespace qu {

enum class ReservationStatus { RESERVED, NONE };

struct ReservationResult {
    ReservationStatus status = ReservationStatus::NONE;
    std::vector<Task> tasks;
};

class TaskStore {
public:
    explicit TaskStore(const std::string& dbPath);
    ~TaskStore();

    void save(const Task& task);
    void update(const Task& task);
    void remove(const Task& task);

    std::optional<Task> findById(const std::string& id) const;
    std::size_t countPending() const;
    std::size_t countQueued() const; // PENDING + RESERVED
    std::vector<Task> findPending(Ordering ordering) const;

    void enqueueIfCapacity(Task& task, std::size_t maxQueueSize, Ordering ordering);

    ReservationResult reserveBatch(
        std::size_t limit,
        Ordering ordering,
        const std::string& instanceId,
        std::chrono::seconds reservationTimeout
    );

    std::optional<Task> claimReserved(
        const std::string& taskId,
        const std::string& reservationId,
        const std::string& reservedBy,
        const std::string& workerId,
        std::chrono::seconds visibilityTimeout,
        std::chrono::seconds maxExecutionTime
    );

    std::size_t releaseExpiredReservations();

    enum class AckStatus {
        ACKED,           // RUNNING → SUCCESS
        ALREADY_SUCCESS, // duplicate / lost-ACK retry
        REJECTED         // wrong state or attempt_id
    };

    AckStatus ack(const std::string& taskId, const std::string& attemptId);

    enum class FailStatus { FAILED_RETRY, FAILED_DLQ, FAILED_TERMINAL, REJECTED };

    FailStatus failAttempt(
        const std::string& taskId,
        const std::string& attemptId,
        const std::string& reason,
        int maxRetries,
        bool enableDLQ
    );

    std::size_t releaseExpiredLeases(int maxRetries, bool enableDLQ);

    enum class HeartbeatStatus { EXTENDED, REJECTED };

    HeartbeatStatus heartbeat(
        const std::string& taskId,
        const std::string& attemptId,
        std::chrono::seconds extension
    );

private:
    sqlite3* db = nullptr;
    mutable std::recursive_mutex dbMutex_;

    void createTables();
    Task readTaskFromStatement(sqlite3_stmt* statement) const;
};

} // namespace qu
