#include "qu/persistence/TaskStore.h"
#include <stdexcept>
#include <iostream>
#include <cstdint>
#include <chrono>
#include <utility>
#include <filesystem>
#include <optional>

// helper function to convert std::chrono::system_clock::time_point to Unix timestamp in milliseconds
static std::int64_t toUnixMillis(
    const std::chrono::system_clock::time_point& time
) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        time.time_since_epoch()
    ).count();
}


namespace qu {
    TaskStore::TaskStore(const std::string& dbPath) {
        const std::filesystem::path path(dbPath);
        if (path.has_parent_path() && !path.parent_path().empty()) {
            std::filesystem::create_directories(path.parent_path());
        }

        int result = sqlite3_open(dbPath.c_str(), &this->db);
        if (result != SQLITE_OK) {
            std::string error = sqlite3_errmsg(this->db);
            sqlite3_close(this->db);
            this->db = nullptr;

            throw std::runtime_error(
                "Failed to open SQLite database: " + error
            );
        }
        createTables();
        std::cout << "SQLite database connection established\n";
    }

    TaskStore::~TaskStore() {
        if (this->db != nullptr) {
            sqlite3_close(this->db);
        }
    }

    void TaskStore::createTables() {
        const char* sql = R"(
            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY,
                state INTEGER NOT NULL,
                retry_count INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                started_at INTEGER,
                finished_at INTEGER,
                sequence INTEGER
            );
        )";
        char* errorMessage = nullptr;
        int result = sqlite3_exec(
            this->db,
            sql,
            nullptr,
            nullptr,
            &errorMessage
        );

        if (result != SQLITE_OK) {
            std::string error = errorMessage;
            sqlite3_free(errorMessage);
            throw std::runtime_error(
                "Failed to create tasks table: " + error
            );
        }
    }

    void TaskStore::save(const Task& task) {
        const char* sql = R"(
            INSERT INTO tasks (
                id,
                state,
                retry_count,
                created_at,
                started_at,
                finished_at,
                sequence
            )
            VALUES (?, ?, ?, ?, ?, ?, ?);
        )";
        sqlite3_stmt* statement = nullptr; // pointer to sqlite insert statement
        int result = sqlite3_prepare_v2(
            this->db,
            sql,
            -1,
            &statement,
            nullptr
        );
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to prepare INSERT: " +
                std::string(sqlite3_errmsg(this->db))
            );
        }
        // Bind task values so they can be understood by sqlite3 c++ and inserted into the database
        sqlite3_bind_text(
            statement,
            1,
            task.id.c_str(),
            -1,
            SQLITE_TRANSIENT
        );
        sqlite3_bind_int(
            statement,
            2,
            static_cast<int>(task.state)
        );
        sqlite3_bind_int(
            statement,
            3,
            task.retry_count
        );
        sqlite3_bind_int64(
            statement,
            4,
            toUnixMillis(task.created_at)
        );
        if (task.started_at.has_value()) {
            sqlite3_bind_int64(
                statement,
                5,
                toUnixMillis(task.started_at.value())
            );
        } else {
            sqlite3_bind_null(statement, 5);
        }
        if (task.finished_at.has_value()) {
            sqlite3_bind_int64(
                statement,
                6,
                toUnixMillis(task.finished_at.value())
            );
        } else {
            sqlite3_bind_null(statement, 6);
        }
        if (task.sequence.has_value()) {
            sqlite3_bind_int64(
                statement,
                7,
                static_cast<sqlite3_int64>(
                    task.sequence.value()
                )
            );
        } else {
            sqlite3_bind_null(statement, 7);
        }
        result = sqlite3_step(statement);
        if (result != SQLITE_DONE) {
            // clean up statement before throwing an exception to avoid memory leaks
            sqlite3_finalize(statement);

            throw std::runtime_error(
                "Failed to insert task: " +
                std::string(sqlite3_errmsg(this->db))
            );
        }
        // clean up statement after successful execution to avoid memory leaks
        sqlite3_finalize(statement);
    }

    std::size_t TaskStore::countPending() const {
        const char* sql = R"(
            SELECT COUNT(*)
            FROM tasks
            WHERE state = ?;
        )";
        sqlite3_stmt* statement = nullptr;
        int result = sqlite3_prepare_v2(
            this->db,
            sql,
            -1,
            &statement,
            nullptr
        );
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to prepare count query: " +
                std::string(sqlite3_errmsg(this->db))
            );
        }
        sqlite3_bind_int(
            statement,
            1,
            static_cast<int>(TaskState::PENDING)
        );
        result = sqlite3_step(statement);
        if (result != SQLITE_ROW) {
            sqlite3_finalize(statement);

            throw std::runtime_error(
                "Failed to count pending tasks: " +
                std::string(sqlite3_errmsg(this->db))
            );
        }
        std::size_t count =
            static_cast<std::size_t>(
                sqlite3_column_int64(statement, 0)
            );
        sqlite3_finalize(statement);
        return count;
    }

    void TaskStore::update(const Task& task) {
        const char* sql = R"(
            UPDATE tasks
            SET
                state = ?,
                retry_count = ?,
                started_at = ?,
                finished_at = ?,
                sequence = ?
            WHERE id = ?;
        )";
        sqlite3_stmt* statement = nullptr;
        int result = sqlite3_prepare_v2(
            db,
            sql,
            -1,
            &statement,
            nullptr
        );
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to prepare UPDATE: " +
                std::string(sqlite3_errmsg(db))
            );
        }
        sqlite3_bind_int(
            statement,
            1,
            static_cast<int>(task.state)
        );
        sqlite3_bind_int(
            statement,
            2,
            task.retry_count
        );
        if (task.started_at.has_value()) {
            sqlite3_bind_int64(
                statement,
                3,
                toUnixMillis(task.started_at.value())
            );
        } else {
            sqlite3_bind_null(statement, 3);
        }
        if (task.finished_at.has_value()) {
            sqlite3_bind_int64(
                statement,
                4,
                toUnixMillis(task.finished_at.value())
            );
        } else {
            sqlite3_bind_null(statement, 4);
        }
        if (task.sequence.has_value()) {
            sqlite3_bind_int64(
                statement,
                5,
                static_cast<sqlite3_int64>(
                    task.sequence.value()
                )
            );
        } else {
            sqlite3_bind_null(statement, 5);
        }
        sqlite3_bind_text(
            statement,
            6,
            task.id.c_str(),
            -1,
            SQLITE_TRANSIENT
        );
        result = sqlite3_step(statement);
        if (result != SQLITE_DONE) {
            std::string error = sqlite3_errmsg(db);

            sqlite3_finalize(statement);

            throw std::runtime_error(
                "Failed to update task: " + error
            );
        }
        if (sqlite3_changes(db) != 1) {
            sqlite3_finalize(statement);

            throw std::runtime_error(
                "Task does not exist: " + task.id
            );
        }
        sqlite3_finalize(statement);
    }

    void TaskStore::enqueueIfCapacity(
        Task& task,
        std::size_t maxQueueSize,
        Ordering ordering
    ) {

        int result = sqlite3_exec(
            db,
            "BEGIN IMMEDIATE;",
            nullptr,
            nullptr,
            nullptr
        );
        if (result != SQLITE_OK) {

            throw std::runtime_error(
                "Failed to begin transaction: " +
                std::string(sqlite3_errmsg(db))
            );
        }
        try {
            const char* countSql = R"(
                SELECT COUNT(*)
                FROM tasks
                WHERE state = ?;
            )";
            sqlite3_stmt* countStatement = nullptr;
            result = sqlite3_prepare_v2(
                db,
                countSql,
                -1,
                &countStatement,
                nullptr
            );
            if (result != SQLITE_OK) {
                throw std::runtime_error(
                    "Failed to prepare count query: " +
                    std::string(sqlite3_errmsg(db))
                );
            }
            sqlite3_bind_int(
                countStatement,
                1,
                static_cast<int>(TaskState::PENDING)
            );
            result = sqlite3_step(countStatement);
            if (result != SQLITE_ROW) {
                sqlite3_finalize(countStatement);
                throw std::runtime_error(
                    "Failed to count pending tasks"
                );
            }
            std::size_t pendingCount =
                static_cast<std::size_t>(
                    sqlite3_column_int64(
                        countStatement,
                        0
                    )
                );

            sqlite3_finalize(countStatement);
            if (pendingCount >= maxQueueSize) {
                sqlite3_exec(
                    db,
                    "ROLLBACK;",
                    nullptr,
                    nullptr,
                    nullptr
                );
                throw std::runtime_error(
                    "Queue capacity exceeded"
                );
            }
            if (ordering == Ordering::FIFO) {
                const char* sequenceSql = R"(
                    SELECT COALESCE(MAX(sequence), 0) + 1
                    FROM tasks;
                )";
                sqlite3_stmt* sequenceStatement = nullptr;
                result = sqlite3_prepare_v2(
                    db,
                    sequenceSql,
                    -1,
                    &sequenceStatement,
                    nullptr
                );
                if (result != SQLITE_OK) {
                    throw std::runtime_error(
                        "Failed to prepare sequence query: " +
                        std::string(sqlite3_errmsg(db))
                    );
                }
                result = sqlite3_step(sequenceStatement);
                if (result != SQLITE_ROW) {
                    sqlite3_finalize(sequenceStatement);
                    throw std::runtime_error(
                        "Failed to generate task sequence"
                    );
                }
                std::uint64_t sequence =
                    static_cast<std::uint64_t>(
                        sqlite3_column_int64(
                            sequenceStatement,
                            0
                        )
                    );
                sqlite3_finalize(sequenceStatement);

                task.sequence = sequence;
            }
            else {

                task.sequence = std::nullopt;
            }
            const char* insertSql = R"(
                INSERT INTO tasks (
                    id,
                    state,
                    retry_count,
                    created_at,
                    started_at,
                    finished_at,
                    sequence
                )
                VALUES (?, ?, ?, ?, ?, ?, ?);
            )";
            sqlite3_stmt* insertStatement = nullptr;
            result = sqlite3_prepare_v2(
                db,
                insertSql,
                -1,
                &insertStatement,
                nullptr
            );
            if (result != SQLITE_OK) {
                throw std::runtime_error(
                    "Failed to prepare INSERT: " +
                    std::string(sqlite3_errmsg(db))
                );
            }
            sqlite3_bind_text(
                insertStatement,
                1,
                task.id.c_str(),
                -1,
                SQLITE_TRANSIENT
            );
            sqlite3_bind_int(
                insertStatement,
                2,
                static_cast<int>(task.state)
            );
            sqlite3_bind_int(
                insertStatement,
                3,
                task.retry_count
            );
            sqlite3_bind_int64(
                insertStatement,
                4,
                toUnixMillis(task.created_at)
            );
            if (task.started_at.has_value()) {
                sqlite3_bind_int64(
                    insertStatement,
                    5,
                    toUnixMillis(
                        task.started_at.value()
                    )
                );
            } else {
                sqlite3_bind_null(
                    insertStatement,
                    5
                );
            }
            if (task.finished_at.has_value()) {
                sqlite3_bind_int64(
                    insertStatement,
                    6,
                    toUnixMillis(
                        task.finished_at.value()
                    )
                );
            } else {
                sqlite3_bind_null(
                    insertStatement,
                    6
                );
            }
            if (task.sequence.has_value()) {
                sqlite3_bind_int64(
                    insertStatement,
                    7,
                    static_cast<sqlite3_int64>(
                        task.sequence.value()
                    )
                );
            } else {
                sqlite3_bind_null(
                    insertStatement,
                    7
                );
            }
            result = sqlite3_step(insertStatement);
            if (result != SQLITE_DONE) {
                std::string error =
                    sqlite3_errmsg(db);
                sqlite3_finalize(insertStatement);
                throw std::runtime_error(
                    "Failed to insert task: " + error
                );
            }
            sqlite3_finalize(insertStatement);
            result = sqlite3_exec(
                db,
                "COMMIT;",
                nullptr,
                nullptr,
                nullptr
            );
            if (result != SQLITE_OK) {
                throw std::runtime_error(
                    "Failed to commit transaction: " +
                    std::string(sqlite3_errmsg(db))
                );
            }
        }
        catch (...) {
            sqlite3_exec(
                db,
                "ROLLBACK;",
                nullptr,
                nullptr,
                nullptr
            );
            throw;
        }
    }


    std::vector<Task> TaskStore::findPending(
        Ordering ordering
    ) const {

        const char* sql;

        if (ordering == Ordering::FIFO) {

            sql = R"(
                SELECT
                    id,
                    state,
                    retry_count,
                    created_at,
                    started_at,
                    finished_at,
                    sequence
                FROM tasks
                WHERE state = ?
                ORDER BY sequence ASC;
            )";

        } else {

            sql = R"(
                SELECT
                    id,
                    state,
                    retry_count,
                    created_at,
                    started_at,
                    finished_at,
                    sequence
                FROM tasks
                WHERE state = ?;
            )";
        }

        sqlite3_stmt* statement = nullptr;

        int result = sqlite3_prepare_v2(
            db,
            sql,
            -1,
            &statement,
            nullptr
        );

        if (result != SQLITE_OK) {

            throw std::runtime_error(
                "Failed to prepare pending query: " +
                std::string(sqlite3_errmsg(db))
            );
        }

        sqlite3_bind_int(
            statement,
            1,
            static_cast<int>(TaskState::PENDING)
        );

        std::vector<Task> tasks;

        while (true) {

            result = sqlite3_step(statement);

            if (result == SQLITE_DONE) {
                break;
            }

            if (result != SQLITE_ROW) {

                sqlite3_finalize(statement);

                throw std::runtime_error(
                    "Failed to read pending tasks: " +
                    std::string(sqlite3_errmsg(db))
                );
            }

            Task task;

            task.id =
                reinterpret_cast<const char*>(
                    sqlite3_column_text(statement, 0)
                );

            task.state =
                static_cast<TaskState>(
                    sqlite3_column_int(statement, 1)
                );

            task.retry_count =
                sqlite3_column_int(statement, 2);

            auto createdMillis =
                sqlite3_column_int64(statement, 3);

            task.created_at =
                std::chrono::system_clock::time_point(
                    std::chrono::milliseconds(
                        createdMillis
                    )
                );

            if (sqlite3_column_type(statement, 4)
                != SQLITE_NULL) {

                auto startedMillis =
                    sqlite3_column_int64(statement, 4);

                task.started_at =
                    std::chrono::system_clock::time_point(
                        std::chrono::milliseconds(
                            startedMillis
                        )
                    );
            }

            if (sqlite3_column_type(statement, 5)
                != SQLITE_NULL) {

                auto finishedMillis =
                    sqlite3_column_int64(statement, 5);

                task.finished_at =
                    std::chrono::system_clock::time_point(
                        std::chrono::milliseconds(
                            finishedMillis
                        )
                    );
            }

            if (sqlite3_column_type(statement, 6)
                != SQLITE_NULL) {

                task.sequence =
                    static_cast<std::uint64_t>(
                        sqlite3_column_int64(statement, 6)
                    );
            }

            tasks.push_back(std::move(task));
        }

        sqlite3_finalize(statement);

        return tasks;
    }

    std::optional<Task> TaskStore::findById(
        const std::string& id
    ) const {
        const char* sql = R"(
            SELECT
                id,
                state,
                retry_count,
                created_at,
                started_at,
                finished_at,
                sequence
            FROM tasks
            WHERE id = ?;
        )";
        sqlite3_stmt* statement = nullptr;
        int result = sqlite3_prepare_v2(
            db,
            sql,
            -1,
            &statement,
            nullptr
        );
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to prepare findById query: " +
                std::string(sqlite3_errmsg(db))
            );
        }
        sqlite3_bind_text(
            statement,
            1,
            id.c_str(),
            -1,
            SQLITE_TRANSIENT
        );
        result = sqlite3_step(statement);
        if (result == SQLITE_DONE) {
            sqlite3_finalize(statement);
            return std::nullopt;
        }
        if (result != SQLITE_ROW) {
            std::string error = sqlite3_errmsg(db);
            sqlite3_finalize(statement);
            throw std::runtime_error(
                "Failed to find task by id: " + error
            );
        }

        Task task;
        task.id =
            reinterpret_cast<const char*>(
                sqlite3_column_text(statement, 0)
            );
        task.state =
            static_cast<TaskState>(
                sqlite3_column_int(statement, 1)
            );
        task.retry_count =
            sqlite3_column_int(statement, 2);
        task.created_at =
            std::chrono::system_clock::time_point(
                std::chrono::milliseconds(
                    sqlite3_column_int64(statement, 3)
                )
            );
        if (sqlite3_column_type(statement, 4) != SQLITE_NULL) {
            task.started_at =
                std::chrono::system_clock::time_point(
                    std::chrono::milliseconds(
                        sqlite3_column_int64(statement, 4)
                    )
                );
        }
        if (sqlite3_column_type(statement, 5) != SQLITE_NULL) {
            task.finished_at =
                std::chrono::system_clock::time_point(
                    std::chrono::milliseconds(
                        sqlite3_column_int64(statement, 5)
                    )
                );
        }
        if (sqlite3_column_type(statement, 6) != SQLITE_NULL) {
            task.sequence =
                static_cast<std::uint64_t>(
                    sqlite3_column_int64(statement, 6)
                );
        }

        sqlite3_finalize(statement);
        return task;
    }

    void TaskStore::remove(const Task& task) {
        const char* sql = R"(
            DELETE FROM tasks
            WHERE id = ?;
        )";
        sqlite3_stmt* statement = nullptr;
        int result = sqlite3_prepare_v2(
            db,
            sql,
            -1,
            &statement,
            nullptr
        );
        if (result != SQLITE_OK) {
            throw std::runtime_error(
                "Failed to prepare DELETE: " +
                std::string(sqlite3_errmsg(db))
            );
        }
        sqlite3_bind_text(
            statement,
            1,
            task.id.c_str(),
            -1,
            SQLITE_TRANSIENT
        );
        result = sqlite3_step(statement);
        if (result != SQLITE_DONE) {
            std::string error = sqlite3_errmsg(db);
            sqlite3_finalize(statement);
            throw std::runtime_error(
                "Failed to delete task: " + error
            );
        }
        sqlite3_finalize(statement);
    }

}