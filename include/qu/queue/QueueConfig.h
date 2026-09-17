#pragma once

#include <chrono>
#include <cstddef>

#include "Ordering.h"

namespace qu {

struct QueueConfig {
    std::size_t maxQueueSize = 10000;

    std::chrono::seconds visibilityTimeout =
        std::chrono::seconds(30);

    int maxRetries = 3;

    int workerConcurrency = 5;

    bool enableDLQ = true;

    Ordering ordering = Ordering::FIFO;
};

}
