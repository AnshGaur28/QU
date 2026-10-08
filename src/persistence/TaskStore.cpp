#include "qu/persistence/TaskStore.h"

#include "qu/util/Uuid.h"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace {

std::int64_t toUnixMillis(const std::chrono::system_clock::time_point& time) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(time.time_since_epoch()).count();
}

std::chrono::system_clock::time_point fromUnixMillis(std::int64_t millis) {
    return std::chrono::system_clock::time_point(std::chrono::milliseconds(millis));
}

const char* kFullTaskSelectColumns = R"(
    id,
    queue_id,
    dedupe_id,
    group_id,
    state,
    retry_count,
    created_at,
    started_at,
    finished_at,
    sequence,
    reservation_id,
    reserved_by,
    reservation_until,
    attempt_id,
    claimed_by,
    lease_until,
    execution_deadline,
    failure_reason
)";

void bindOptionalText(sqlite3_stmt* statement, int index, const std::optional<std::string>& value) {
    if (value.has_value()) {
        sqlite3_bind_text(statement, index, value->c_str(), -1, SQLITE_TRANSIENT);
    } else {
        sqlite3_bind_null(statement, index);
    }
}

void bindOptionalTime(
    sqlite3_stmt* statement,
    int index,
    const std::optional<std::chrono::system_clock::time_point>& value
) {
    if (value.has_value()) {
        sqlite3_bind_int64(statement, index, toUnixMillis(*value));
    } else {
        sqlite3_bind_null(statement, index);
    }
}

std::optional<std::string> readOptionalText(sqlite3_stmt* statement, int index) {
    if (sqlite3_column_type(statement, index) == SQLITE_NULL) {
        return std::nullopt;
    }
    return reinterpret_cast<const char*>(sqlite3_column_text(statement, index));
}

std::optional<std::chrono::system_clock::time_point>
readOptionalTime(sqlite3_stmt* statement, int index) {
    if (sqlite3_column_type(statement, index) == SQLITE_NULL) {
        return std::nullopt;
    }
    return fromUnixMillis(sqlite3_column_int64(statement, index));
}

} // namespace

namespace qu {

TaskStore::TaskStore(const std::string& dbPath) {
    const std::filesystem::path path(dbPath);
    if (path.has_parent_path() && !path.parent_path().empty()) {
        std::filesystem::create_directories(path.parent_path());
    }

    int result = sqlite3_open(dbPath.c_str(), &db);
    if (result != SQLITE_OK) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_close(db);
        db = nullptr;
        throw std::runtime_error("Failed to open SQLite database: " + error);
    }
    createTables();
}

TaskStore::~TaskStore() {
    if (db != nullptr) {
        sqlite3_close(db);
    }
}

void TaskStore::createTables() {
    const char* sql = R"(
        CREATE TABLE IF NOT EXISTS tasks (
            id TEXT PRIMARY KEY,

            queue_id TEXT NOT NULL,
            dedupe_id TEXT NOT NULL,
            group_id TEXT,

            state INTEGER NOT NULL,
            retry_count INTEGER NOT NULL DEFAULT 0,

            created_at INTEGER NOT NULL,
            started_at INTEGER,
            finished_at INTEGER,

            sequence INTEGER,

            reservation_id TEXT,
            reserved_by TEXT,
            reservation_until INTEGER,

            attempt_id TEXT,
            claimed_by TEXT,
            lease_until INTEGER,
            execution_deadline INTEGER,

            failure_reason TEXT,

            UNIQUE(queue_id, dedupe_id)
        );

        CREATE INDEX IF NOT EXISTS idx_tasks_queue_state
        ON tasks(queue_id, state);

        CREATE INDEX IF NOT EXISTS idx_tasks_fifo
        ON tasks(queue_id, group_id, sequence);

        CREATE INDEX IF NOT EXISTS idx_tasks_reservation
        ON tasks(state, reservation_until);

        CREATE INDEX IF NOT EXISTS idx_tasks_lease
        ON tasks(state, lease_until);
    )";

    char* errorMessage = nullptr;
    const int result = sqlite3_exec(db, sql, nullptr, nullptr, &errorMessage);
    if (result != SQLITE_OK) {
        std::string error = errorMessage ? errorMessage : "Failed to create task tables";
        sqlite3_free(errorMessage);
        throw std::runtime_error(error);
    }
}

Task TaskStore::readTaskFromStatement(sqlite3_stmt* statement) const {
    Task task;
    task.id = reinterpret_cast<const char*>(sqlite3_column_text(statement, 0));
    task.queue_id = reinterpret_cast<const char*>(sqlite3_column_text(statement, 1));
    task.dedupe_id = reinterpret_cast<const char*>(sqlite3_column_text(statement, 2));
    task.group_id = readOptionalText(statement, 3);
    task.state = static_cast<TaskState>(sqlite3_column_int(statement, 4));
    task.retry_count = sqlite3_column_int(statement, 5);
    task.created_at = fromUnixMillis(sqlite3_column_int64(statement, 6));
    task.started_at = readOptionalTime(statement, 7);
    task.finished_at = readOptionalTime(statement, 8);

    if (sqlite3_column_type(statement, 9) != SQLITE_NULL) {
        task.sequence = static_cast<std::uint64_t>(sqlite3_column_int64(statement, 9));
    }

    task.reservation_id = readOptionalText(statement, 10);
    task.reserved_by = readOptionalText(statement, 11);
    task.reservation_until = readOptionalTime(statement, 12);
    task.attempt_id = readOptionalText(statement, 13);
    task.claimed_by = readOptionalText(statement, 14);
    task.lease_until = readOptionalTime(statement, 15);
    task.execution_deadline = readOptionalTime(statement, 16);
    task.failure_reason = readOptionalText(statement, 17);
    return task;
}

void TaskStore::save(const Task& task) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const char* sql = R"(
        INSERT INTO tasks (
            id,
            queue_id,
            dedupe_id,
            group_id,
            state,
            retry_count,
            created_at,
            started_at,
            finished_at,
            sequence,
            reservation_id,
            reserved_by,
            reservation_until,
            attempt_id,
            claimed_by,
            lease_until,
            execution_deadline
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error("Failed to prepare INSERT: " + std::string(sqlite3_errmsg(db)));
    }

    sqlite3_bind_text(statement, 1, task.id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 2, task.queue_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 3, task.dedupe_id.c_str(), -1, SQLITE_TRANSIENT);
    bindOptionalText(statement, 4, task.group_id);
    sqlite3_bind_int(statement, 5, static_cast<int>(task.state));
    sqlite3_bind_int(statement, 6, task.retry_count);
    sqlite3_bind_int64(statement, 7, toUnixMillis(task.created_at));
    bindOptionalTime(statement, 8, task.started_at);
    bindOptionalTime(statement, 9, task.finished_at);
    if (task.sequence.has_value()) {
        sqlite3_bind_int64(statement, 10, static_cast<sqlite3_int64>(*task.sequence));
    } else {
        sqlite3_bind_null(statement, 10);
    }
    bindOptionalText(statement, 11, task.reservation_id);
    bindOptionalText(statement, 12, task.reserved_by);
    bindOptionalTime(statement, 13, task.reservation_until);
    bindOptionalText(statement, 14, task.attempt_id);
    bindOptionalText(statement, 15, task.claimed_by);
    bindOptionalTime(statement, 16, task.lease_until);
    bindOptionalTime(statement, 17, task.execution_deadline);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to insert task: " + error);
    }
    sqlite3_finalize(statement);
}

void TaskStore::update(const Task& task) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const char* sql = R"(
        UPDATE tasks
        SET
            state = ?,
            retry_count = ?,
            started_at = ?,
            finished_at = ?,
            sequence = ?,
            reservation_id = ?,
            reserved_by = ?,
            reservation_until = ?,
            attempt_id = ?,
            claimed_by = ?,
            lease_until = ?,
            execution_deadline = ?
        WHERE id = ?;
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error("Failed to prepare UPDATE: " + std::string(sqlite3_errmsg(db)));
    }

    sqlite3_bind_int(statement, 1, static_cast<int>(task.state));
    sqlite3_bind_int(statement, 2, task.retry_count);
    bindOptionalTime(statement, 3, task.started_at);
    bindOptionalTime(statement, 4, task.finished_at);
    if (task.sequence.has_value()) {
        sqlite3_bind_int64(statement, 5, static_cast<sqlite3_int64>(*task.sequence));
    } else {
        sqlite3_bind_null(statement, 5);
    }
    bindOptionalText(statement, 6, task.reservation_id);
    bindOptionalText(statement, 7, task.reserved_by);
    bindOptionalTime(statement, 8, task.reservation_until);
    bindOptionalText(statement, 9, task.attempt_id);
    bindOptionalText(statement, 10, task.claimed_by);
    bindOptionalTime(statement, 11, task.lease_until);
    bindOptionalTime(statement, 12, task.execution_deadline);
    sqlite3_bind_text(statement, 13, task.id.c_str(), -1, SQLITE_TRANSIENT);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to update task: " + error);
    }
    if (sqlite3_changes(db) != 1) {
        sqlite3_finalize(statement);
        throw std::runtime_error("Task does not exist: " + task.id);
    }
    sqlite3_finalize(statement);
}

void TaskStore::remove(const Task& task) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const char* sql = R"(
        DELETE FROM tasks
        WHERE id = ?;
    )";
    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error("Failed to prepare DELETE: " + std::string(sqlite3_errmsg(db)));
    }
    sqlite3_bind_text(statement, 1, task.id.c_str(), -1, SQLITE_TRANSIENT);
    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to delete task: " + error);
    }
    sqlite3_finalize(statement);
}

std::optional<Task> TaskStore::findById(const std::string& id) const {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    std::string sql = std::string("SELECT ") + kFullTaskSelectColumns + " FROM tasks WHERE id = ?;";
    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql.c_str(), -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare findById query: " + std::string(sqlite3_errmsg(db))
        );
    }

    sqlite3_bind_text(statement, 1, id.c_str(), -1, SQLITE_TRANSIENT);
    result = sqlite3_step(statement);
    if (result == SQLITE_DONE) {
        sqlite3_finalize(statement);
        return std::nullopt;
    }
    if (result != SQLITE_ROW) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to find task by id: " + error);
    }

    Task task = readTaskFromStatement(statement);
    sqlite3_finalize(statement);
    return task;
}

std::size_t TaskStore::countPending() const {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const char* sql = R"(
        SELECT COUNT(*)
        FROM tasks
        WHERE state = ?;
    )";
    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare count query: " + std::string(sqlite3_errmsg(db))
        );
    }
    sqlite3_bind_int(statement, 1, static_cast<int>(TaskState::PENDING));
    result = sqlite3_step(statement);
    if (result != SQLITE_ROW) {
        sqlite3_finalize(statement);
        throw std::runtime_error(
            "Failed to count pending tasks: " + std::string(sqlite3_errmsg(db))
        );
    }
    const std::size_t count = static_cast<std::size_t>(sqlite3_column_int64(statement, 0));
    sqlite3_finalize(statement);
    return count;
}

std::size_t TaskStore::countQueued() const {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const char* sql = R"(
        SELECT COUNT(*)
        FROM tasks
        WHERE state IN (?, ?);
    )";
    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare queued count query: " + std::string(sqlite3_errmsg(db))
        );
    }
    sqlite3_bind_int(statement, 1, static_cast<int>(TaskState::PENDING));
    sqlite3_bind_int(statement, 2, static_cast<int>(TaskState::RESERVED));
    result = sqlite3_step(statement);
    if (result != SQLITE_ROW) {
        sqlite3_finalize(statement);
        throw std::runtime_error(
            "Failed to count queued tasks: " + std::string(sqlite3_errmsg(db))
        );
    }
    const std::size_t count = static_cast<std::size_t>(sqlite3_column_int64(statement, 0));
    sqlite3_finalize(statement);
    return count;
}

std::vector<Task> TaskStore::findPending(Ordering ordering) const {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    std::string sql =
        std::string("SELECT ") + kFullTaskSelectColumns + " FROM tasks WHERE state = ?";
    if (ordering == Ordering::FIFO) {
        sql += " ORDER BY sequence ASC";
    }
    sql += ";";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql.c_str(), -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare pending query: " + std::string(sqlite3_errmsg(db))
        );
    }

    sqlite3_bind_int(statement, 1, static_cast<int>(TaskState::PENDING));

    std::vector<Task> tasks;
    while (true) {
        result = sqlite3_step(statement);
        if (result == SQLITE_DONE) {
            break;
        }
        if (result != SQLITE_ROW) {
            sqlite3_finalize(statement);
            throw std::runtime_error(
                "Failed to read pending tasks: " + std::string(sqlite3_errmsg(db))
            );
        }
        tasks.push_back(readTaskFromStatement(statement));
    }

    sqlite3_finalize(statement);
    return tasks;
}

void TaskStore::enqueueIfCapacity(Task& task, std::size_t maxQueueSize, Ordering ordering) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    int result = sqlite3_exec(db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error("Failed to begin transaction: " + std::string(sqlite3_errmsg(db)));
    }

    try {
        const char* countSql = R"(
            SELECT COUNT(*) FROM tasks
            WHERE queue_id = ?
            AND state IN (?, ?);
        )";
        sqlite3_stmt* countStatement = nullptr;
        result = sqlite3_prepare_v2(db, countSql, -1, &countStatement, nullptr);
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to prepare count query: " + std::string(sqlite3_errmsg(db))
            );
        }
        sqlite3_bind_text(countStatement, 1, task.queue_id.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_int(countStatement, 2, static_cast<int>(TaskState::PENDING));
        sqlite3_bind_int(countStatement, 3, static_cast<int>(TaskState::RESERVED));
        result = sqlite3_step(countStatement);
        if (result != SQLITE_ROW) {
            sqlite3_finalize(countStatement);
            throw std::runtime_error("Failed to count queued tasks");
        }
        const std::size_t queuedCount =
            static_cast<std::size_t>(sqlite3_column_int64(countStatement, 0));
        sqlite3_finalize(countStatement);

        if (queuedCount >= maxQueueSize) {
            throw std::runtime_error("Queue capacity exceeded");
        }

        // checking for dedupe_id uniqueness and rejecting duplicates is done in the same
        // transaction to avoid race conditions.
        const char* dedupeSql = R"(
            SELECT id, state FROM tasks
            WHERE queue_id = ?
            AND dedupe_id = ?;
        )";

        sqlite3_stmt* dedupeStatement = nullptr;
        result = sqlite3_prepare_v2(db, dedupeSql, -1, &dedupeStatement, nullptr);
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to prepare dedupe query: " + std::string(sqlite3_errmsg(db))
            );
        }
        sqlite3_bind_text(dedupeStatement, 1, task.queue_id.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(dedupeStatement, 2, task.dedupe_id.c_str(), -1, SQLITE_TRANSIENT);
        result = sqlite3_step(dedupeStatement);
        if (result == SQLITE_ROW) {
            sqlite3_finalize(dedupeStatement);
            throw std::runtime_error("Duplicate dedupe_id: " + task.dedupe_id);
        }
        sqlite3_finalize(dedupeStatement);

        if (ordering == Ordering::FIFO) {
            const char* sequenceSql = R"(
                SELECT COALESCE(MAX(sequence), 0) + 1
                FROM tasks
                WHERE queue_id = ?
                AND group_id = ?;
            )";
            sqlite3_stmt* sequenceStatement = nullptr;
            result = sqlite3_prepare_v2(db, sequenceSql, -1, &sequenceStatement, nullptr);
            if (result != SQLITE_OK) {
                throw std::runtime_error(
                    "Failed to prepare sequence query: " + std::string(sqlite3_errmsg(db))
                );
            }
            if (!task.group_id.has_value()) {
                sqlite3_finalize(sequenceStatement);
                throw std::runtime_error("FIFO requires group_id for sequence assignment");
            }
            sqlite3_bind_text(sequenceStatement, 1, task.queue_id.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(sequenceStatement, 2, task.group_id->c_str(), -1, SQLITE_TRANSIENT);
            result = sqlite3_step(sequenceStatement);
            if (result != SQLITE_ROW) {
                sqlite3_finalize(sequenceStatement);
                throw std::runtime_error("Failed to generate task sequence");
            }
            task.sequence = static_cast<std::uint64_t>(sqlite3_column_int64(sequenceStatement, 0));
            sqlite3_finalize(sequenceStatement);
        } else {
            task.sequence = std::nullopt;
        }

        task.reservation_id = std::nullopt;
        task.reserved_by = std::nullopt;
        task.reservation_until = std::nullopt;
        task.attempt_id = std::nullopt;
        task.claimed_by = std::nullopt;
        task.lease_until = std::nullopt;
        task.execution_deadline = std::nullopt;

        save(task);

        result = sqlite3_exec(db, "COMMIT;", nullptr, nullptr, nullptr);
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to commit transaction: " + std::string(sqlite3_errmsg(db))
            );
        }
    } catch (...) {
        sqlite3_exec(db, "ROLLBACK;", nullptr, nullptr, nullptr);
        throw;
    }
}

ReservationResult TaskStore::reserveBatch(
    std::size_t limit,
    Ordering ordering,
    const std::string& instanceId,
    std::chrono::seconds reservationTimeout
) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    if (limit == 0) {
        return {ReservationStatus::NONE, {}};
    }

    int result = sqlite3_exec(db, "BEGIN IMMEDIATE;", nullptr, nullptr, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to begin reservation transaction: " + std::string(sqlite3_errmsg(db))
        );
    }

    try {
        const auto now = std::chrono::system_clock::now();
        // Reservations must be claimable in the same millisecond they are created.
        // A zero timeout would set reservation_until == now and fail `until > now`.
        const auto effectiveTimeout = reservationTimeout > std::chrono::seconds::zero()
                                          ? reservationTimeout
                                          : std::chrono::seconds(1);
        const auto reservationUntil = now + effectiveTimeout;
        const auto reservationUntilMillis = toUnixMillis(reservationUntil);

        std::string selectSql = std::string("SELECT ") + kFullTaskSelectColumns +
                                " FROM tasks t "
                                "WHERE t.state = ?";
        if (ordering == Ordering::FIFO) {
            selectSql += R"(
                AND NOT EXISTS (
                    SELECT 1
                    FROM tasks earlier
                    WHERE earlier.queue_id = t.queue_id
                    AND earlier.group_id = t.group_id
                    AND earlier.sequence < t.sequence
                    AND earlier.state IN (?, ?, ?)
                )
                ORDER BY t.queue_id, t.group_id, t.sequence ASC
            )";
        }
        selectSql += " LIMIT ?;";

        sqlite3_stmt* selectStatement = nullptr;
        result = sqlite3_prepare_v2(db, selectSql.c_str(), -1, &selectStatement, nullptr);
        if (result != SQLITE_OK) {
            throw std::runtime_error(sqlite3_errmsg(db));
        }

        int bindIndex = 1;
        sqlite3_bind_int(selectStatement, bindIndex++, static_cast<int>(TaskState::PENDING));
        if (ordering == Ordering::FIFO) {
            sqlite3_bind_int(selectStatement, bindIndex++, static_cast<int>(TaskState::PENDING));
            sqlite3_bind_int(selectStatement, bindIndex++, static_cast<int>(TaskState::RESERVED));
            sqlite3_bind_int(selectStatement, bindIndex++, static_cast<int>(TaskState::RUNNING));
        }
        sqlite3_bind_int(selectStatement, bindIndex++, static_cast<int>(limit));

        std::vector<Task> selected;
        while ((result = sqlite3_step(selectStatement)) == SQLITE_ROW) {
            selected.push_back(readTaskFromStatement(selectStatement));
        }
        sqlite3_finalize(selectStatement);
        if (result != SQLITE_DONE) {
            throw std::runtime_error(sqlite3_errmsg(db));
        }

        std::vector<Task> reservedTasks;
        reservedTasks.reserve(selected.size());

        for (Task& task : selected) {
            const std::string reservationId = generateUuid();

            const char* updateSql = R"(
                UPDATE tasks
                SET
                    state = ?,
                    reservation_id = ?,
                    reserved_by = ?,
                    reservation_until = ?
                WHERE id = ?
                  AND state = ?;
            )";

            sqlite3_stmt* updateStatement = nullptr;
            result = sqlite3_prepare_v2(db, updateSql, -1, &updateStatement, nullptr);
            if (result != SQLITE_OK) {
                throw std::runtime_error(sqlite3_errmsg(db));
            }

            sqlite3_bind_int(updateStatement, 1, static_cast<int>(TaskState::RESERVED));
            sqlite3_bind_text(updateStatement, 2, reservationId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(updateStatement, 3, instanceId.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_int64(updateStatement, 4, reservationUntilMillis);
            sqlite3_bind_text(updateStatement, 5, task.id.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_int(updateStatement, 6, static_cast<int>(TaskState::PENDING));

            result = sqlite3_step(updateStatement);
            if (result != SQLITE_DONE) {
                std::string error = sqlite3_errmsg(db);
                sqlite3_finalize(updateStatement);
                throw std::runtime_error(error);
            }

            if (sqlite3_changes(db) != 1) {
                sqlite3_finalize(updateStatement);
                continue;
            }
            sqlite3_finalize(updateStatement);

            task.state = TaskState::RESERVED;
            task.reservation_id = reservationId;
            task.reserved_by = instanceId;
            task.reservation_until = reservationUntil;
            reservedTasks.push_back(std::move(task));
        }

        result = sqlite3_exec(db, "COMMIT;", nullptr, nullptr, nullptr);
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to commit reservations: " + std::string(sqlite3_errmsg(db))
            );
        }

        return {
            reservedTasks.empty() ? ReservationStatus::NONE : ReservationStatus::RESERVED,
            std::move(reservedTasks)
        };
    } catch (...) {
        sqlite3_exec(db, "ROLLBACK;", nullptr, nullptr, nullptr);
        throw;
    }
}

std::optional<Task> TaskStore::claimReserved(
    const std::string& taskId,
    const std::string& reservationId,
    const std::string& reservedBy,
    const std::string& workerId,
    std::chrono::seconds visibilityTimeout,
    std::chrono::seconds maxExecutionTime
) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const auto now = std::chrono::system_clock::now();
    const auto leaseUntil = now + visibilityTimeout;
    const auto executionDeadline = now + maxExecutionTime;
    const std::string attemptId = generateUuid();
    const auto nowMillis = toUnixMillis(now);

    const char* sql = R"(
        UPDATE tasks
        SET
            state = ?,
            started_at = ?,
            finished_at = NULL,
            attempt_id = ?,
            claimed_by = ?,
            lease_until = ?,
            execution_deadline = ?,
            reservation_id = NULL,
            reserved_by = NULL,
            reservation_until = NULL
        WHERE id = ?
          AND state = ?
          AND reservation_id = ?
          AND reserved_by = ?
          AND reservation_until > ?;
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare claimReserved: " + std::string(sqlite3_errmsg(db))
        );
    }

    sqlite3_bind_int(statement, 1, static_cast<int>(TaskState::RUNNING));
    sqlite3_bind_int64(statement, 2, nowMillis);
    sqlite3_bind_text(statement, 3, attemptId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 4, workerId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(statement, 5, toUnixMillis(leaseUntil));
    sqlite3_bind_int64(statement, 6, toUnixMillis(executionDeadline));
    sqlite3_bind_text(statement, 7, taskId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(statement, 8, static_cast<int>(TaskState::RESERVED));
    sqlite3_bind_text(statement, 9, reservationId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 10, reservedBy.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(statement, 11, nowMillis);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to claim reserved task: " + error);
    }

    if (sqlite3_changes(db) != 1) {
        sqlite3_finalize(statement);
        return std::nullopt;
    }
    sqlite3_finalize(statement);

    auto task = findById(taskId);
    if (!task.has_value()) {
        throw std::runtime_error("Claimed task disappeared: " + taskId);
    }
    return task;
}

std::size_t TaskStore::releaseExpiredReservations() {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const auto nowMillis = toUnixMillis(std::chrono::system_clock::now());

    const char* sql = R"(
        UPDATE tasks
        SET
            state = ?,
            reservation_id = NULL,
            reserved_by = NULL,
            reservation_until = NULL
        WHERE state = ?
          AND reservation_until <= ?;
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare releaseExpiredReservations: " + std::string(sqlite3_errmsg(db))
        );
    }

    sqlite3_bind_int(statement, 1, static_cast<int>(TaskState::PENDING));
    sqlite3_bind_int(statement, 2, static_cast<int>(TaskState::RESERVED));
    sqlite3_bind_int64(statement, 3, nowMillis);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to release expired reservations: " + error);
    }

    const std::size_t released = static_cast<std::size_t>(sqlite3_changes(db));
    sqlite3_finalize(statement);
    return released;
}

TaskStore::AckStatus TaskStore::ack(const std::string& taskId, const std::string& attemptId) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const auto nowMillis = toUnixMillis(std::chrono::system_clock::now());

    const char* sql = R"(
        UPDATE tasks
        SET
            state = ?,
            finished_at = ?,
            lease_until = NULL,
            execution_deadline = NULL
        WHERE id = ?
          AND state = ?
          AND attempt_id = ?;
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error("Failed to prepare ack: " + std::string(sqlite3_errmsg(db)));
    }

    sqlite3_bind_int(statement, 1, static_cast<int>(TaskState::SUCCESS));
    sqlite3_bind_int64(statement, 2, nowMillis);
    sqlite3_bind_text(statement, 3, taskId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(statement, 4, static_cast<int>(TaskState::RUNNING));
    sqlite3_bind_text(statement, 5, attemptId.c_str(), -1, SQLITE_TRANSIENT);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to ack task: " + error);
    }

    const int changed = sqlite3_changes(db);
    sqlite3_finalize(statement);

    if (changed == 1) {
        return AckStatus::ACKED;
    }

    // --- D: idempotent path ---
    auto task = findById(taskId);
    if (!task.has_value()) {
        return AckStatus::REJECTED;
    }
    if (task->state == TaskState::SUCCESS) {
        return AckStatus::ALREADY_SUCCESS;
    }
    return AckStatus::REJECTED;
}

TaskStore::FailStatus TaskStore::failAttempt(
    const std::string& taskId,
    const std::string& attemptId,
    const std::string& reason,
    int maxRetries,
    bool enableDLQ
) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    auto task = findById(taskId);
    if (!task.has_value() || task->state != TaskState::RUNNING ||
        task->attempt_id !=
            attemptId) { // either task not found, or not running, or attempt_id mismatch
        return FailStatus::REJECTED;
    }
    const int nextRetry = task->retry_count + 1;

    TaskState nextState = TaskState::PENDING;
    FailStatus status = FailStatus::FAILED_RETRY;
    std::optional<std::chrono::system_clock::time_point> finishedAt;

    if (nextRetry >= maxRetries) {
        finishedAt = std::chrono::system_clock::now();
        if (enableDLQ) {
            nextState = TaskState::DLQ;
            status = FailStatus::FAILED_DLQ;
        } else {
            nextState = TaskState::FAILED;
            status = FailStatus::FAILED_TERMINAL;
        }
    }

    const char* sql = R"(
        UPDATE tasks
        SET
            state = ?,
            retry_count = ?,
            failure_reason = ?,
            finished_at = ?,
            started_at = NULL,
            attempt_id = NULL,
            claimed_by = NULL,
            lease_until = NULL,
            execution_deadline = NULL,
            reservation_id = NULL,
            reserved_by = NULL,
            reservation_until = NULL
        WHERE id = ?
          AND state = ?
          AND attempt_id = ?;
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare failAttempt: " + std::string(sqlite3_errmsg(db))
        );
    }

    sqlite3_bind_int(statement, 1, static_cast<int>(nextState));
    sqlite3_bind_int(statement, 2, nextRetry);
    sqlite3_bind_text(statement, 3, reason.c_str(), -1, SQLITE_TRANSIENT);
    bindOptionalTime(statement, 4, finishedAt);
    sqlite3_bind_text(statement, 5, taskId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(statement, 6, static_cast<int>(TaskState::RUNNING));
    sqlite3_bind_text(statement, 7, attemptId.c_str(), -1, SQLITE_TRANSIENT);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to fail task: " + error);
    }

    const int changed = sqlite3_changes(db);
    sqlite3_finalize(statement);

    if (changed != 1) {
        return FailStatus::REJECTED;
    }
    return status;
}

std::size_t TaskStore::releaseExpiredLeases(int maxRetries, bool enableDLQ) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const auto nowMillis = toUnixMillis(std::chrono::system_clock::now());
    const TaskState terminal = enableDLQ ? TaskState::DLQ : TaskState::FAILED;

    const char* sql = R"(
        UPDATE tasks
        SET
            retry_count = retry_count + 1,
            failure_reason = CASE
                WHEN execution_deadline IS NOT NULL AND execution_deadline <= ? THEN 'execution deadline exceeded'
                ELSE 'lease expired'
            END,
            state = CASE
                WHEN retry_count + 1 >= ? THEN ?
                ELSE ?
            END,
            finished_at = CASE
                WHEN retry_count + 1 >= ? THEN ?
                ELSE NULL
            END,
            started_at = NULL,
            attempt_id = NULL,
            claimed_by = NULL,
            lease_until = NULL,
            execution_deadline = NULL,
            reservation_id = NULL,
            reserved_by = NULL,
            reservation_until = NULL
        WHERE state = ?
          AND (
                (lease_until IS NOT NULL AND lease_until <= ?)
                OR (execution_deadline IS NOT NULL AND execution_deadline <= ?)
          );
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error(
            "Failed to prepare releaseExpiredLeases: " + std::string(sqlite3_errmsg(db))
        );
    }

    sqlite3_bind_int64(statement, 1, nowMillis);
    sqlite3_bind_int(statement, 2, maxRetries);
    sqlite3_bind_int(statement, 3, static_cast<int>(terminal));
    sqlite3_bind_int(statement, 4, static_cast<int>(TaskState::PENDING));
    sqlite3_bind_int(statement, 5, maxRetries);
    sqlite3_bind_int64(statement, 6, nowMillis);
    sqlite3_bind_int(statement, 7, static_cast<int>(TaskState::RUNNING));
    sqlite3_bind_int64(statement, 8, nowMillis);
    sqlite3_bind_int64(statement, 9, nowMillis);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to release expired leases: " + error);
    }

    const std::size_t released = static_cast<std::size_t>(sqlite3_changes(db));
    sqlite3_finalize(statement);
    return released;
}

TaskStore::HeartbeatStatus TaskStore::heartbeat(
    const std::string& taskId,
    const std::string& attemptId,
    std::chrono::seconds extension
) {
    std::lock_guard<std::recursive_mutex> lock(dbMutex_);
    const auto now = std::chrono::system_clock::now();
    const auto nowMillis = toUnixMillis(now);
    const auto candidate = toUnixMillis(now + extension);

    const char* sql = R"(
        UPDATE tasks
        SET lease_until = MIN(?, execution_deadline)
        WHERE id = ?
          AND state = ?
          AND attempt_id = ?
          AND lease_until > ?
          AND execution_deadline > ?;
    )";

    sqlite3_stmt* statement = nullptr;
    int result = sqlite3_prepare_v2(db, sql, -1, &statement, nullptr);
    if (result != SQLITE_OK) {
        throw std::runtime_error("Failed to prepare heartbeat: " + std::string(sqlite3_errmsg(db)));
    }

    sqlite3_bind_int64(statement, 1, candidate);
    sqlite3_bind_text(statement, 2, taskId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(statement, 3, static_cast<int>(TaskState::RUNNING));
    sqlite3_bind_text(statement, 4, attemptId.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int64(statement, 5, nowMillis);
    sqlite3_bind_int64(statement, 6, nowMillis);

    result = sqlite3_step(statement);
    if (result != SQLITE_DONE) {
        std::string error = sqlite3_errmsg(db);
        sqlite3_finalize(statement);
        throw std::runtime_error("Failed to heartbeat task: " + error);
    }

    const int changed = sqlite3_changes(db);
    sqlite3_finalize(statement);
    return changed == 1 ? HeartbeatStatus::EXTENDED : HeartbeatStatus::REJECTED;
}

} // namespace qu
