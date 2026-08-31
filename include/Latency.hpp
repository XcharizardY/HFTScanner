#pragma once

#include <atomic>
#include <cstdint>
#include <limits>

#if defined(_MSC_VER)
#include <intrin.h>
#elif defined(__i386__) || defined(__x86_64__)
#include <x86intrin.h>
#endif

namespace hft {

// RDTSC is intentionally used only for *relative* pipeline measurements.
// It is not a wall clock and must not be used for exchange timestamps. On
// modern invariant-TSC systems the values are stable enough to compare paths;
// keep a process on a single core when collecting strict distributions.
inline uint64_t readCycleCounter() noexcept {
#if defined(_MSC_VER)
    return __rdtsc();
#elif defined(__i386__) || defined(__x86_64__)
    return __rdtsc();
#else
    return 0;
#endif
}

inline void cpuRelax() noexcept {
#if defined(_MSC_VER)
    _mm_pause();
#elif defined(__i386__) || defined(__x86_64__)
    _mm_pause();
#endif
}

struct PipelineTimestamps {
    uint64_t ingress_cycles = 0;
    uint64_t parsed_cycles = 0;
    uint64_t dequeued_cycles = 0;
    uint64_t decision_cycles = 0;
};

// Deliberately aggregate-only telemetry: it has no allocation, locks, or
// logging in the strategy hot path. `snapshot()` is safe for an observer.
struct PipelineLatencySnapshot {
    uint64_t samples = 0;
    uint64_t ingress_to_parse_cycles = 0;
    uint64_t parse_to_dequeue_cycles = 0;
    uint64_t dequeue_to_decision_cycles = 0;
    uint64_t total_cycles = 0;
};

class alignas(64) PipelineLatencyTracker {
public:
    void record(const PipelineTimestamps& t) noexcept {
        if (t.ingress_cycles == 0 || t.parsed_cycles < t.ingress_cycles ||
            t.dequeued_cycles < t.parsed_cycles || t.decision_cycles < t.dequeued_cycles) {
            return;
        }
        samples_.fetch_add(1, std::memory_order_relaxed);
        ingress_to_parse_.fetch_add(t.parsed_cycles - t.ingress_cycles, std::memory_order_relaxed);
        parse_to_dequeue_.fetch_add(t.dequeued_cycles - t.parsed_cycles,
                                    std::memory_order_relaxed);
        dequeue_to_decision_.fetch_add(t.decision_cycles - t.dequeued_cycles,
                                       std::memory_order_relaxed);
        total_.fetch_add(t.decision_cycles - t.ingress_cycles, std::memory_order_relaxed);
    }

    PipelineLatencySnapshot snapshot() const noexcept {
        return {samples_.load(std::memory_order_relaxed),
                ingress_to_parse_.load(std::memory_order_relaxed),
                parse_to_dequeue_.load(std::memory_order_relaxed),
                dequeue_to_decision_.load(std::memory_order_relaxed),
                total_.load(std::memory_order_relaxed)};
    }

private:
    std::atomic<uint64_t> samples_{0};
    std::atomic<uint64_t> ingress_to_parse_{0};
    std::atomic<uint64_t> parse_to_dequeue_{0};
    std::atomic<uint64_t> dequeue_to_decision_{0};
    std::atomic<uint64_t> total_{0};
};

} // namespace hft
