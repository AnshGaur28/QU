#pragma once

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

#include "TaskState.h"

namespace qu {

struct Task {
    std::string id;

    TaskState state = TaskState::INVALID;

    std::chrono::system_clock::time_point created_at{};

    std::optional<std::chrono::system_clock::time_point> started_at;

    std::optional<std::chrono::system_clock::time_point> finished_at;

    int retry_count = 0;

    std::optional<std::uint64_t> sequence;
};

}
