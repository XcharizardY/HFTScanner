#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

#include "MarketEvent.hpp"

namespace hft {

// Opt-in recorder for raw WebSocket frames. Disk I/O runs exclusively on a
// writer thread; the live network callback only copies a frame into the
// bounded handoff queue. The .hftcap format applies RLE when useful and
// otherwise stores raw bytes, so it remains deterministic and dependency-free.
class FrameRecorder {
public:
    explicit FrameRecorder(std::filesystem::path path, size_t max_pending_frames = 16'384);
    ~FrameRecorder();

    FrameRecorder(const FrameRecorder&) = delete;
    FrameRecorder& operator=(const FrameRecorder&) = delete;

    void record(ExchangeId exchange, std::string_view payload);
    void stop();
    uint64_t droppedFrames() const noexcept { return dropped_frames_.load(std::memory_order_relaxed); }

private:
    struct Frame {
        uint64_t timestamp_ns;
        ExchangeId exchange;
        std::string payload;
    };

    void writerLoop();

    std::filesystem::path path_;
    size_t max_pending_frames_;
    std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<Frame> pending_;
    bool stopping_ = false;
    std::thread writer_;
    std::atomic<uint64_t> dropped_frames_{0};
};

struct ReplayFrame {
    uint64_t timestamp_ns = 0;
    ExchangeId exchange{};
    std::string payload;
};

// Deterministically replays captured raw frames into a supplied decoder. A
// speed of 0 bypasses waits (ideal for regression/benchmark runs); 1.0 uses
// original inter-frame timing. It deliberately has no live socket.
class ReplayClient {
public:
    using Handler = std::function<void(const ReplayFrame&)>;
    static bool replay(const std::filesystem::path& path, const Handler& handler,
                       double speed = 0.0);
};

} // namespace hft
