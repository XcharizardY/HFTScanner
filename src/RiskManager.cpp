#include "RiskManager.hpp"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <cmath>

namespace hft {

RiskManager::RiskManager(RiskLimits limits)
    : limits_(limits), tokens_(limits.order_rate_burst), last_refill_(std::chrono::steady_clock::now()) {}

void RiskManager::refillTokens() {
    auto now = std::chrono::steady_clock::now();
    double elapsed_sec = std::chrono::duration<double>(now - last_refill_).count();
    last_refill_ = now;
    tokens_ = std::min(limits_.order_rate_burst, tokens_ + elapsed_sec * limits_.order_rate_per_sec);
}

bool RiskManager::approve(double notional_usd, std::string* reject_reason) {
    auto fail = [&](const std::string& reason) {
        if (reject_reason) *reject_reason = reason;
        return false;
    };

    if (tripped_.load(std::memory_order_relaxed)) {
        return fail("kill switch is tripped");
    }

    std::lock_guard lock(mutex_);

    if (open_orders_.size() >= limits_.max_open_orders) {
        return fail("max_open_orders limit reached (" +
                     std::to_string(limits_.max_open_orders) + ")");
    }

    refillTokens();
    if (tokens_ < 1.0) {
        return fail("order rate limit exceeded");
    }

    if (exposure_usd_ + notional_usd > limits_.max_notional_exposure_usd) {
        // Deliberately does NOT trip the kill switch here -- this is the
        // normal, expected case of "risk manager did its job and said
        // no." Tripping is reserved for adjustExposure() pushing exposure
        // over the limit through fills that already happened, which is a
        // fundamentally different situation: capital is already
        // deployed, not merely requested.
        return fail("would exceed max_notional_exposure_usd (" +
                     std::to_string(limits_.max_notional_exposure_usd) + ")");
    }

    // Consume the token only once every other check has passed, so a
    // rejected-for-other-reasons order doesn't burn rate-limit budget.
    tokens_ -= 1.0;
    return true;
}

void RiskManager::onOrderOpened(const std::string& client_order_id, double notional_usd,
                                double requested_qty) {
    std::lock_guard lock(mutex_);
    OpenOrder& order = open_orders_[client_order_id];
    order.reserved_notional = notional_usd;
    order.booked_notional = notional_usd;
    order.requested_qty = requested_qty;
    order.filled_qty = 0.0;
    exposure_usd_ += notional_usd;
    if (exposure_usd_ < 0.0) exposure_usd_ = 0.0;
}

void RiskManager::onFill(const std::string& client_order_id, double filled_qty_delta,
                         double fill_price) {
    if (!(filled_qty_delta > 0.0)) return;
    if (!std::isfinite(fill_price) || fill_price <= 0.0) {
        // A fill without a usable price cannot be reconciled against the
        // reservation. Leave the reservation in place and let
        // onOrderClosed() release whatever remains when the order reaches a
        // terminal state; logging this makes the gap visible rather than
        // silently misstating exposure.
        spdlog::warn("[risk] ignoring fill with invalid price {} for order {}", fill_price,
                     client_order_id);
        return;
    }

    bool should_trip = false;
    std::string trip_reason;

    {
        std::lock_guard lock(mutex_);
        auto it = open_orders_.find(client_order_id);
        if (it == open_orders_.end()) return; // unknown / untracked (e.g. flatten) order
        OpenOrder& order = it->second;
        if (!(order.requested_qty > 0.0)) return; // no quantity basis to pro-rate against

        const double reserved_per_unit = order.reserved_notional / order.requested_qty;
        // Release only the reservation still attached to unfilled quantity;
        // a quantity delta beyond the requested size (overfill) has no
        // reservation left to convert, but its actual notional still counts.
        const double remaining_qty = std::max(0.0, order.requested_qty - order.filled_qty);
        const double reserved_qty = std::min(filled_qty_delta, remaining_qty);
        const double reserved_for_fill = reserved_per_unit * reserved_qty;
        const double actual_notional = fill_price * filled_qty_delta;

        // Replace the reservation for this fill with what it actually
        // cost. A worse fill raises exposure; a better one lowers it.
        const double adjustment = actual_notional - reserved_for_fill;
        exposure_usd_ += adjustment;
        if (exposure_usd_ < 0.0) exposure_usd_ = 0.0;
        order.booked_notional = std::max(0.0, order.booked_notional + adjustment);
        order.filled_qty += filled_qty_delta;

        if (exposure_usd_ > limits_.max_notional_exposure_usd) {
            should_trip = true;
            trip_reason = "post-fill exposure (" + std::to_string(exposure_usd_) +
                          ") exceeds max_notional_exposure_usd (" +
                          std::to_string(limits_.max_notional_exposure_usd) + ")";
        }
    } // lock released before trip() throws -- see onOrderClosed()'s note

    if (should_trip) trip(trip_reason);
}

void RiskManager::onOrderClosed(const std::string& client_order_id, bool was_rejected) {
    bool should_trip = false;
    std::string trip_reason;

    {
        std::lock_guard lock(mutex_);
        auto it = open_orders_.find(client_order_id);
        if (it != open_orders_.end()) {
            exposure_usd_ -= it->second.booked_notional;
            if (exposure_usd_ < 0.0) exposure_usd_ = 0.0;
            open_orders_.erase(it);
        }

        if (was_rejected) {
            ++consecutive_rejects_;
            if (consecutive_rejects_ >= limits_.max_consecutive_rejects) {
                should_trip = true;
                trip_reason = "max_consecutive_rejects reached (" +
                              std::to_string(limits_.max_consecutive_rejects) + ")";
            }
        } else {
            consecutive_rejects_ = 0;
        }
    } // lock released here -- trip() must never be called while mutex_ is
      // held, since it throws, and any caller further up the stack might
      // reasonably expect to be able to take the same lock during unwinding.

    if (should_trip) {
        trip(trip_reason);
    }
}

void RiskManager::adjustExposure(double delta_usd) {
    std::lock_guard lock(mutex_);
    exposure_usd_ += delta_usd;
    // Exposure is deployed capital, not P&L: a flatten that closes a
    // position at a better price can mathematically drive the running
    // total below zero, but "less than no capital deployed" isn't a
    // meaningful state and would distort later approve() checks.
    if (exposure_usd_ < 0.0) exposure_usd_ = 0.0;
    if (exposure_usd_ > limits_.max_notional_exposure_usd) {
        // Unlike approve()'s rejection path, this means capital is
        // *already committed* beyond the limit -- e.g. a market order
        // filled at worse slippage than the notional it was approved
        // for. That's the catastrophic case the class comment describes.
        std::string reason = "post-fill exposure (" + std::to_string(exposure_usd_) +
                              ") exceeds max_notional_exposure_usd (" +
                              std::to_string(limits_.max_notional_exposure_usd) + ")";
        spdlog::critical("RISK KILL SWITCH: {}", reason);
        tripped_.store(true, std::memory_order_relaxed);
        throw RiskKillSwitch(reason);
    }
}

size_t RiskManager::openOrderCount() const {
    std::lock_guard lock(mutex_);
    return open_orders_.size();
}

double RiskManager::currentExposureUsd() const {
    std::lock_guard lock(mutex_);
    return exposure_usd_;
}

void RiskManager::trip(const std::string& reason) {
    spdlog::critical("RISK KILL SWITCH: {}", reason);
    tripped_.store(true, std::memory_order_relaxed);
    throw RiskKillSwitch(reason);
}

void RiskManager::resetKillSwitch() {
    std::lock_guard lock(mutex_);
    tripped_.store(false, std::memory_order_relaxed);
    consecutive_rejects_ = 0;
    spdlog::warn("risk kill switch manually reset");
}

} // namespace hft
