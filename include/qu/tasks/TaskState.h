#pragma once

namespace qu {
    enum class TaskState {
        INVALID,
        PENDING,
        RUNNING,
        SUCCESS,
        FAILED,
        DLQ
    };
}