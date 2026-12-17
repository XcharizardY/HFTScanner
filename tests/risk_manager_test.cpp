// Regression tests for RiskManager -- the risk gate is meant to be the
// one thing execution logic literally cannot route around, so it gets
// the same "verify with real assertions, don't just eyeball it" treatment
// as the Kraken checksum implementation.
#include "RiskManager.hpp"

#include <cstdio>

using hft::RiskKillSwitch;
using hft::RiskLimits;
using hft::RiskManager;

namespace {

int g_failures = 0;

void check(bool cond, const char* what) {
    if (!cond) {
        std::fprintf(stderr, "FAILED: %s\n", what);
        ++g_failures;
    } else {
        std::printf("ok: %s\n", what);
    }
}

void testMaxOpenOrders() {
    RiskLimits limits;
    limits.max_open_orders = 2;
    limits.order_rate_burst = 100; // not what this test is exercising
    limits.order_rate_per_sec = 100;
    limits.max_notional_exposure_usd = 1'000'000;
    RiskManager rm(limits);

    check(rm.approve(100.0), "open-order cap: 1st order approved");
    rm.onOrderOpened("a", 100.0);
    check(rm.approve(100.0), "open-order cap: 2nd order approved");
    rm.onOrderOpened("b", 100.0);

    std::string reason;
    check(!rm.approve(100.0, &reason), "open-order cap: 3rd order rejected while 2 are open");
    check(reason.find("max_open_orders") != std::string::npos,
          "open-order cap: rejection reason mentions the limit");

    rm.onOrderClosed("a", /*was_rejected=*/false);
    check(rm.approve(100.0), "open-order cap: order approved again after one closes");
}

void testRateLimit() {
    RiskLimits limits;
    limits.max_open_orders = 1000;
    limits.order_rate_burst = 2;
    limits.order_rate_per_sec = 0.0001; // effectively no refill within test runtime
    limits.max_notional_exposure_usd = 1'000'000;
    RiskManager rm(limits);

    check(rm.approve(1.0), "rate limit: 1st order within burst");
    rm.onOrderOpened("a", 1.0);
    rm.onOrderClosed("a", false);
    check(rm.approve(1.0), "rate limit: 2nd order within burst");
    rm.onOrderClosed("b", false);

    std::string reason;
    check(!rm.approve(1.0, &reason), "rate limit: 3rd order exceeds burst with no refill");
    check(reason.find("rate") != std::string::npos, "rate limit: rejection reason mentions rate");
}

void testExposureCap() {
    RiskLimits limits;
    limits.max_open_orders = 1000;
    limits.order_rate_burst = 1000;
    limits.order_rate_per_sec = 1000;
    limits.max_notional_exposure_usd = 500.0;
    RiskManager rm(limits);

    check(rm.approve(400.0), "exposure cap: order under the cap approved");
    rm.onOrderOpened("a", 400.0);

    std::string reason;
    check(!rm.approve(200.0, &reason),
          "exposure cap: order that would push total over the cap is rejected");
    check(reason.find("exposure") != std::string::npos,
          "exposure cap: rejection reason mentions exposure");

    check(rm.approve(100.0), "exposure cap: order that exactly fills remaining budget approved");
}

void testConsecutiveRejectsTripsKillSwitch() {
    RiskLimits limits;
    limits.max_consecutive_rejects = 3;
    limits.max_open_orders = 1000;
    limits.order_rate_burst = 1000;
    limits.order_rate_per_sec = 1000;
    limits.max_notional_exposure_usd = 1'000'000;
    RiskManager rm(limits);

    rm.onOrderOpened("a", 10.0);
    rm.onOrderClosed("a", /*was_rejected=*/true);
    check(!rm.isTripped(), "consecutive rejects: not tripped after 1 reject");

    rm.onOrderOpened("b", 10.0);
    rm.onOrderClosed("b", true);
    check(!rm.isTripped(), "consecutive rejects: not tripped after 2 rejects");

    rm.onOrderOpened("c", 10.0);
    bool threw = false;
    try {
        rm.onOrderClosed("c", true);
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(threw, "consecutive rejects: 3rd consecutive reject throws RiskKillSwitch");
    check(rm.isTripped(), "consecutive rejects: kill switch is tripped after throwing");

    std::string reason;
    check(!rm.approve(1.0, &reason), "consecutive rejects: approve() rejects everything once tripped");
    check(reason.find("kill switch") != std::string::npos,
          "consecutive rejects: rejection reason mentions the kill switch");

    rm.resetKillSwitch();
    check(!rm.isTripped(), "consecutive rejects: resetKillSwitch() re-arms the manager");
}

void testFillAdjustmentConvertsReservation() {
    RiskLimits limits;
    limits.max_open_orders = 1000;
    limits.order_rate_burst = 1000;
    limits.order_rate_per_sec = 1000;
    limits.max_notional_exposure_usd = 5000.0;
    RiskManager rm(limits);

    // Two legs of 4 units @ 100 each = 400 reserved per leg.
    rm.onOrderOpened("buy", 400.0, /*requested_qty=*/4.0);
    rm.onOrderOpened("sell", 400.0, 4.0);
    check(rm.currentExposureUsd() == 800.0,
          "fill adjustment: two legs book combined 800 exposure");

    // Buy leg fills at 110 (10% slippage): actual notional 440 replaces the
    // 400 reservation for the filled quantity.
    rm.onFill("buy", 4.0, 110.0);
    check(rm.currentExposureUsd() == 840.0,
          "fill adjustment: worse fill raises exposure by 40 (440 actual vs 400 reserved)");

    // Closing the order releases its booked 440 exactly once; the other leg
    // remains at 400.
    rm.onOrderClosed("buy", false);
    check(rm.currentExposureUsd() == 400.0,
          "fill adjustment: closing filled order releases its actual booked notional");
    check(rm.openOrderCount() == 1, "fill adjustment: closed order removed from ledger");

    // Partial fill then cancel: exposure is released in full on close.
    rm.onFill("sell", 1.5, 100.0);
    check(rm.currentExposureUsd() == 400.0,
          "fill adjustment: fill at reserved price leaves exposure unchanged");
    rm.onOrderClosed("sell", false);
    check(rm.currentExposureUsd() == 0.0,
          "fill adjustment: closing partially filled order releases remaining reservation");
}

void testFillSlippageViaOnFillTripsKillSwitch() {
    RiskLimits limits;
    limits.max_open_orders = 1000;
    limits.order_rate_burst = 1000;
    limits.order_rate_per_sec = 1000;
    limits.max_notional_exposure_usd = 500.0;
    RiskManager rm(limits);

    check(rm.approve(490.0), "onFill slippage: order approved under cap");
    rm.onOrderOpened("a", 490.0, 4.9); // 100 per unit

    bool threw = false;
    try {
        rm.onFill("a", 4.9, 105.0); // actual 514.5 > 500 cap
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(threw, "onFill slippage: slipped fill over cap throws RiskKillSwitch");
    check(rm.isTripped(), "onFill slippage: kill switch is tripped");
}

void testFillSlippageTripsKillSwitch() {
    RiskLimits limits;
    limits.max_open_orders = 1000;
    limits.order_rate_burst = 1000;
    limits.order_rate_per_sec = 1000;
    limits.max_notional_exposure_usd = 500.0;
    RiskManager rm(limits);

    check(rm.approve(490.0), "fill slippage: order under the cap approved");
    rm.onOrderOpened("a", 490.0);

    // Simulate a market order that filled at worse-than-expected notional
    // (slippage) -- this pushes *already-committed* exposure over the
    // cap, which is the catastrophic case, distinct from approve()
    // rejecting a request that hasn't happened yet.
    bool threw = false;
    try {
        rm.adjustExposure(50.0); // 490 + 50 = 540 > 500 cap
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(threw, "fill slippage: post-fill exposure over cap throws RiskKillSwitch");
    check(rm.isTripped(), "fill slippage: kill switch is tripped");
}

} // namespace

int main() {
    testMaxOpenOrders();
    testRateLimit();
    testExposureCap();
    testConsecutiveRejectsTripsKillSwitch();
    testFillAdjustmentConvertsReservation();
    testFillSlippageViaOnFillTripsKillSwitch();
    testFillSlippageTripsKillSwitch();

    if (g_failures > 0) {
        std::fprintf(stderr, "\n%d test(s) FAILED\n", g_failures);
        return 1;
    }
    std::printf("\nall tests passed\n");
    return 0;
}
