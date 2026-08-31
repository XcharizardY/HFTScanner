#include "OrderTypes.hpp"

#include <chrono>

namespace hft {

ClientOrderIdGenerator::ClientOrderIdGenerator() {
    process_start_ms_ = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

std::string ClientOrderIdGenerator::next() {
    uint64_t n = counter_.fetch_add(1, std::memory_order_relaxed);
    return "hft-" + std::to_string(process_start_ms_) + "-" + std::to_string(n);
}

} // namespace hft
