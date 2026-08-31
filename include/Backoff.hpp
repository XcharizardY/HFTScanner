#pragma once

#include <algorithm>
#include <chrono>
#include <random>

namespace hft {

// Exponential backoff with jitter for reconnect scheduling. Doubles the
// current delay on each consecutive failure (capped at max_delay), and
// returns each wait jittered within [0.5x, 1.5x] of that value.
//
// The jitter specifically matters here because this process's Binance and
// Kraken connections (market data and execution alike) tend to fail
// together -- a local network blip, an ISP hiccup, a regional outage --
// so a fixed delay would have all four sockets retry in lockstep. That's
// a small "thundering herd" against the exchanges' own infrastructure the
// moment it recovers, and on some venues a burst of near-simultaneous
// reconnect attempts is itself enough to trip a short-lived rate limit,
// turning one blip into a longer outage. Jitter spreads the retries out
// instead.
class ReconnectBackoff {
public:
    explicit ReconnectBackoff(std::chrono::milliseconds initial = std::chrono::milliseconds(500),
                               std::chrono::milliseconds max_delay = std::chrono::seconds(30))
        : initial_(initial), max_delay_(max_delay), current_(initial), rng_(std::random_device{}()) {}

    // Call when scheduling a reconnect after a failure. Returns the delay
    // to wait this time, and advances internal state so the next call
    // (absent an intervening reset()) returns a longer one.
    std::chrono::milliseconds next() {
        std::uniform_real_distribution<double> jitter(0.5, 1.5);
        auto delay = std::chrono::milliseconds(
            static_cast<int64_t>(static_cast<double>(current_.count()) * jitter(rng_)));
        current_ = std::min(max_delay_, current_ * 2);
        return delay;
    }

    // Call once a connection is confirmed live (e.g. right before entering
    // the steady-state read loop) so the *next* failure starts counting
    // up from `initial` again, rather than continuing from wherever a
    // prior, unrelated outage had escalated to.
    void reset() { current_ = initial_; }

private:
    std::chrono::milliseconds initial_;
    std::chrono::milliseconds max_delay_;
    std::chrono::milliseconds current_;
    std::mt19937 rng_;
};

} // namespace hft
