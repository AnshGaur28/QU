#pragma once

#include "TaskState.h"

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace qu {

struct Task {
    std::string id;

    std::string queue_id;
    std::string dedupe_id;
    std::optional<std::string> group_id;

    TaskState state = TaskState::INVALID;

    std::chrono::system_clock::time_point created_at{};

    std::optional<std::chrono::system_clock::time_point> started_at;

    std::optional<std::chrono::system_clock::time_point> finished_at;

    int retry_count = 0;

    std::optional<std::uint64_t> sequence;

    std::optional<std::string> attempt_id;
    std::optional<std::string> claimed_by;

    std::optional<std::chrono::system_clock::time_point> lease_until;
    std::optional<std::chrono::system_clock::time_point> execution_deadline;

    // Reservation
    std::optional<std::string> reservation_id;
    std::optional<std::string> reserved_by;

    std::optional<std::chrono::system_clock::time_point> reservation_until;

    std::optional<std::string> failure_reason;
};

} // namespace qu
