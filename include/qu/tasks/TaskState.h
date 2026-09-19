#pragma once

namespace qu {
enum class TaskState { INVALID, PENDING, RESERVED, RUNNING, SUCCESS, FAILED, DLQ };
}
