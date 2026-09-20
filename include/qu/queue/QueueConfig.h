#pragma once

#include "Ordering.h"

#include <chrono>
#include <cstddef>

namespace qu {

struct QueueConfig {
    std::size_t maxQueueSize = 10000;

    std::chrono::seconds visibilityTimeout = std::chrono::seconds(30);

    int maxRetries = 3;

    int workerConcurrency = 5;

    bool enableDLQ = true;

    Ordering ordering = Ordering::FIFO;

    std::chrono::seconds maxExecutionTime = std::chrono::seconds(300);

    // Local bounded prefetch buffer.
    std::size_t prefetchSize = 100;
    std::size_t prefetchLowWaterMark = 25;

    // How long QU owns a RESERVED task.
    std::chrono::seconds reservationTimeout{30};

    // Background maintainer: reservation reaper + prefetch refill.
    bool enableMaintenanceThread = true;
    bool enableMaintenanceRefill = true;
    std::chrono::milliseconds maintenanceInterval{500};
};

} // namespace qu
