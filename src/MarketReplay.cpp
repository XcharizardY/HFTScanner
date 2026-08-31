#include "MarketReplay.hpp"

#include <array>
#include <chrono>
#include <fstream>
#include <utility>
#include <vector>

namespace hft {
namespace {
constexpr std::array<char, 8> kMagic{'H', 'F', 'T', 'C', 'A', 'P', '1', '\0'};

enum class Encoding : uint8_t { Raw = 0, Rle = 1 };

struct DiskHeader {
    uint64_t timestamp_ns;
    uint32_t raw_size;
    uint32_t stored_size;
    uint8_t exchange;
    uint8_t encoding;
    uint16_t reserved;
};

std::vector<char> compressRle(std::string_view input) {
    std::vector<char> out;
    out.reserve(input.size());
    for (size_t i = 0; i < input.size();) {
        const char value = input[i];
        uint8_t run = 1;
        while (i + run < input.size() && input[i + run] == value && run < 255) ++run;
        out.push_back(static_cast<char>(run));
        out.push_back(value);
        i += run;
    }
    return out;
}

bool decompressRle(const std::vector<char>& input, uint32_t expected_size, std::string& output) {
    if (input.size() % 2 != 0) return false;
    output.clear();
    output.reserve(expected_size);
    for (size_t i = 0; i < input.size(); i += 2) {
        const auto run = static_cast<unsigned char>(input[i]);
        output.append(run, input[i + 1]);
        if (output.size() > expected_size) return false;
    }
    return output.size() == expected_size;
}

uint64_t steadyNowNs() {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}
} // namespace

FrameRecorder::FrameRecorder(std::filesystem::path path, size_t max_pending_frames)
    : path_(std::move(path)), max_pending_frames_(max_pending_frames),
      writer_([this] { writerLoop(); }) {}

FrameRecorder::~FrameRecorder() { stop(); }

void FrameRecorder::record(ExchangeId exchange, std::string_view payload) {
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    if (pending_.size() >= max_pending_frames_) {
        dropped_frames_.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    pending_.push_back(Frame{steadyNowNs(), exchange, std::string(payload)});
    ready_.notify_one();
}

void FrameRecorder::stop() {
    {
        std::lock_guard lock(mutex_);
        if (stopping_) return;
        stopping_ = true;
    }
    ready_.notify_one();
    if (writer_.joinable()) writer_.join();
}

void FrameRecorder::writerLoop() {
    std::ofstream out(path_, std::ios::binary | std::ios::trunc);
    if (!out) return;
    out.write(kMagic.data(), static_cast<std::streamsize>(kMagic.size()));

    for (;;) {
        Frame frame;
        {
            std::unique_lock lock(mutex_);
            ready_.wait(lock, [this] { return stopping_ || !pending_.empty(); });
            if (pending_.empty() && stopping_) return;
            frame = std::move(pending_.front());
            pending_.pop_front();
        }

        const auto compressed = compressRle(frame.payload);
        const bool use_rle = compressed.size() < frame.payload.size();
        const uint32_t stored_size = static_cast<uint32_t>(
            use_rle ? compressed.size() : frame.payload.size());
        const DiskHeader header{frame.timestamp_ns, static_cast<uint32_t>(frame.payload.size()),
                                stored_size, static_cast<uint8_t>(frame.exchange),
                                static_cast<uint8_t>(use_rle ? Encoding::Rle : Encoding::Raw), 0};
        out.write(reinterpret_cast<const char*>(&header), sizeof(header));
        if (use_rle) out.write(compressed.data(), static_cast<std::streamsize>(compressed.size()));
        else out.write(frame.payload.data(), static_cast<std::streamsize>(frame.payload.size()));
    }
}

bool ReplayClient::replay(const std::filesystem::path& path, const Handler& handler, double speed) {
    if (!handler || speed < 0.0) return false;
    std::ifstream in(path, std::ios::binary);
    std::array<char, kMagic.size()> magic{};
    if (!in.read(magic.data(), static_cast<std::streamsize>(magic.size())) || magic != kMagic) return false;

    uint64_t previous_timestamp = 0;
    while (in.peek() != std::char_traits<char>::eof()) {
        DiskHeader header{};
        if (!in.read(reinterpret_cast<char*>(&header), sizeof(header))) return false;
        std::vector<char> stored(header.stored_size);
        if (!in.read(stored.data(), static_cast<std::streamsize>(stored.size()))) return false;
        std::string payload;
        if (header.encoding == static_cast<uint8_t>(Encoding::Raw)) {
            if (header.raw_size != header.stored_size) return false;
            payload.assign(stored.data(), stored.size());
        } else if (header.encoding == static_cast<uint8_t>(Encoding::Rle)) {
            if (!decompressRle(stored, header.raw_size, payload)) return false;
        } else {
            return false;
        }
        if (speed > 0.0 && previous_timestamp != 0 && header.timestamp_ns >= previous_timestamp) {
            const auto delay = std::chrono::nanoseconds(
                static_cast<uint64_t>((header.timestamp_ns - previous_timestamp) / speed));
            std::this_thread::sleep_for(delay);
        }
        handler(ReplayFrame{header.timestamp_ns, static_cast<ExchangeId>(header.exchange),
                            std::move(payload)});
        previous_timestamp = header.timestamp_ns;
    }
    return true;
}

} // namespace hft
