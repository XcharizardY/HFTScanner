#include "RiskManager.hpp"

#include <spdlog/spdlog.h>

#include <algorithm>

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

    if (open_order_notional_.size() >= limits_.max_open_orders) {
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

void RiskManager::onOrderOpened(const std::string& client_order_id, double notional_usd) {
    std::lock_guard lock(mutex_);
    open_order_notional_[client_order_id] = notional_usd;
    exposure_usd_ += notional_usd;
}

void RiskManager::onOrderClosed(const std::string& client_order_id, bool was_rejected) {
    bool should_trip = false;
    std::string trip_reason;

    {
        std::lock_guard lock(mutex_);
        auto it = open_order_notional_.find(client_order_id);
        if (it != open_order_notional_.end()) {
            exposure_usd_ -= it->second;
            open_order_notional_.erase(it);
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
    return open_order_notional_.size();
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
