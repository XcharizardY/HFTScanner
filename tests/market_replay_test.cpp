#include "MarketReplay.hpp"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <thread>
#include <vector>

namespace {
int failures = 0;

void check(bool condition, const char* label) {
    if (!condition) {
        std::fprintf(stderr, "FAILED: %s\n", label);
        ++failures;
    } else {
        std::printf("ok: %s\n", label);
    }
}
} // namespace

int main() {
    const auto path = std::filesystem::temp_directory_path() / "hft_scanner_replay_test.hftcap";
    {
        hft::FrameRecorder recorder(path);
        recorder.record(hft::ExchangeId::Binance, R"({"b":"1111111111111111"})");
        recorder.record(hft::ExchangeId::Kraken, R"({"a":"2222222222222222"})");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        recorder.stop();
        check(recorder.droppedFrames() == 0, "recorder keeps frames within configured queue capacity");
    }

    std::vector<hft::ReplayFrame> replayed;
    check(hft::ReplayClient::replay(path, [&](const hft::ReplayFrame& frame) {
              replayed.push_back(frame);
          }),
          "replay reads the binary capture");
    check(replayed.size() == 2, "replay retains every recorded frame");
    check(replayed.size() == 2 && replayed[0].exchange == hft::ExchangeId::Binance &&
              replayed[1].exchange == hft::ExchangeId::Kraken,
          "replay preserves exchange ordering");
    check(replayed.size() == 2 && replayed[0].payload.find("111111") != std::string::npos,
          "replay restores compressed payload bytes");

    std::error_code ec;
    std::filesystem::remove(path, ec);
    return failures == 0 ? 0 : 1;
}
