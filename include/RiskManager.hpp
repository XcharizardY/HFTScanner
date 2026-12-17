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
// Thread-safety: approve()/onOrderOpened()/onFill()/onOrderClosed()/
// adjustExposure() are all mutex-protected and safe to call from any
// thread. In this scaffold only ExecutionEngine's thread calls them, but
// the locking cost is cheap relative to a network round trip so there's no
// reason to weaken this later if that changes.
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

    // Reserves `notional_usd` for this order. `requested_qty` is the order's
    // requested quantity; it is used by onFill() to proportionally replace
    // the reservation for filled quantity with the fill's actual notional.
    // Callers that cannot supply a quantity (e.g. a flatten order, which is
    // tracked at zero notional) may omit it.
    void onOrderOpened(const std::string& client_order_id, double notional_usd,
                       double requested_qty = 0.0);

    // Replaces the reserved notional for the filled portion of an order
    // with the fill's actual notional. This is how market-order slippage
    // reaches the exposure ceiling while the order is still live: a fill
    // worse than the price the order was approved at raises tracked
    // exposure, and if that pushes exposure over the ceiling the kill
    // switch trips.
    void onFill(const std::string& client_order_id, double filled_qty_delta, double fill_price);

    // Releases everything this order still has counted against exposure
    // (the unfilled reservation plus the actual notional of any priced
    // fills). Fills already converted their portion to actual notional in
    // onFill(); this removes the order's complete remaining contribution
    // exactly once.
    void onOrderClosed(const std::string& client_order_id, bool was_rejected);

    // Adjusts tracked exposure when an actual notional differs from what
    // was reserved (partial fills, slippage). Safe to call multiple times.
    // Prefer onFill() for normal order fills; this remains for explicit
    // adjustments outside an order's lifecycle.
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

    struct OpenOrder {
        double reserved_notional = 0.0; // original approval basis per unit
        double booked_notional = 0.0;   // this order's current exposure contribution
        double requested_qty = 0.0;
        double filled_qty = 0.0; // priced fills only; see onFill()
    };

    mutable std::mutex mutex_;
    std::unordered_map<std::string, OpenOrder> open_orders_;
    double exposure_usd_ = 0.0;
    size_t consecutive_rejects_ = 0;

    double tokens_;
    std::chrono::steady_clock::time_point last_refill_;

    std::atomic<bool> tripped_{false};
};

} // namespace hft
