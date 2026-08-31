#pragma once

#include <atomic>
#include <chrono>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>

#include "OrderTypes.hpp"

namespace hft {

// Thrown when a hard risk limit is breached. This is not a "log and
// continue" event -- catching it anywhere other than main() to shut the
// process down cleanly defeats its purpose. See README for why this is a
// thrown exception rather than a direct std::exit(1) call.
class RiskKillSwitch : public std::runtime_error {
public:
    explicit RiskKillSwitch(const std::string& reason) : std::runtime_error(reason) {}
};

struct RiskLimits {
    // Hard cap on simultaneously open (non-terminal) orders across both
    // exchanges. An arbitrage attempt fires two orders at once, so this
    // should be an even number if you want "N arb attempts in flight."
    size_t max_open_orders = 2;

    // Token bucket for order submission rate: `rate_per_sec` tokens
    // regenerate per second, up to `burst` tokens banked. Guards against
    // both a runaway strategy loop and exchange-side IP bans for
    // exceeding their request limits.
    double order_rate_per_sec = 5.0;
    double order_rate_burst = 5.0;

    // Hard ceiling on total notional (price * qty, summed across both
    // legs) currently deployed. Exceeding this trips the kill switch --
    // this is not a soft warning.
    double max_notional_exposure_usd = 1000.0;

    // If this many order submissions are rejected by the exchange in a
    // row (across either exchange), trip the kill switch. Catches "the
    // exchange is rejecting everything we send" (bad symbol, insufficient
    // balance, API misconfiguration, etc.) before it burns through rate
    // limit budget for no benefit.
    size_t max_consecutive_rejects = 3;
};

// The single choke point every order must pass through before it's
// allowed onto the wire. Deliberately has no knowledge of exchanges,
// arbitrage logic, or WebSocket transport -- it only knows about limits
// and current exposure, which keeps it easy to reason about and easy to
// unit test in isolation (see tests/risk_manager_test.cpp).
//
// Thread-safety: approve()/onOrderOpened()/onOrderClosed()/onFillNotional()
// are all mutex-protected and safe to call from any thread. In this
// scaffold only ExecutionEngine's thread calls them, but the locking cost
// is cheap relative to a network round trip so there's no reason to
// weaken this later if that changes.
class RiskManager {
public:
    explicit RiskManager(RiskLimits limits = {});

    // Returns true if `notional` (price * qty for this one order) is
    // currently permitted. On approval, the caller is expected to call
    // onOrderOpened() immediately after actually submitting the order (or
    // not at all if it decides not to submit after all) -- approve()
    // itself does not reserve anything, to keep it a pure check.
    //
    // Throws RiskKillSwitch if this call itself pushes exposure over
    // max_notional_exposure_usd -- that specific condition is treated as
    // catastrophic rather than "wait and retry," since it means the
    // caller's own accounting has already let more capital out the door
    // than the limit allows.
    bool approve(double notional_usd, std::string* reject_reason = nullptr);

    void onOrderOpened(const std::string& client_order_id, double notional_usd);
    void onOrderClosed(const std::string& client_order_id, bool was_rejected);

    // Adjusts tracked exposure when a fill's actual notional differs from
    // the order's requested notional (partial fills, slippage on market
    // orders). Safe to call multiple times as fills trickle in.
    void adjustExposure(double delta_usd);

    size_t openOrderCount() const;
    double currentExposureUsd() const;
    bool isTripped() const { return tripped_.load(std::memory_order_relaxed); }

    // Manual, explicit re-arm after investigating a trip. Deliberately
    // not automatic -- see class comment.
    void resetKillSwitch();

private:
    void trip(const std::string& reason);
    void refillTokens();

    RiskLimits limits_;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, double> open_order_notional_;
    double exposure_usd_ = 0.0;
    size_t consecutive_rejects_ = 0;

    double tokens_;
    std::chrono::steady_clock::time_point last_refill_;

    std::atomic<bool> tripped_{false};
};

} // namespace hft
