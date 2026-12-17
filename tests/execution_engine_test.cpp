// Exercise ExecutionEngine's arbitrage lifecycle against fake execution
// clients: the two-leg risk gate, partial-fill flatten sizing, both-legs-
// pending timeouts, and flatten failure escalation. No network involved.
#include "ExecutionEngine.hpp"

#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

using namespace hft;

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

struct PlacedOrder {
    std::string client_order_id;
    std::string symbol;
    OrderSide side;
    double quantity;
};

struct FakeExecutionClient : IExecutionClient {
    bool dispatch_ok = true;
    int place_attempts = 0;
    std::vector<PlacedOrder> placed;
    std::vector<std::string> reconciled;

    bool placeMarketOrder(const std::string& client_order_id, const std::string& symbol,
                          OrderSide side, double quantity) override {
        ++place_attempts;
        if (!dispatch_ok) return false;
        placed.push_back(PlacedOrder{client_order_id, symbol, side, quantity});
        return true;
    }

    void queryOrderStatusAsync(const std::string& client_order_id,
                               const std::string& /*symbol*/) override {
        reconciled.push_back(client_order_id);
    }

    void queryBalancesAsync(const std::string& /*base_asset*/, const std::string& /*quote_asset*/,
                            BalanceCallback callback) override {
        callback(std::nullopt);
    }
};

RiskLimits testLimits(double max_notional = 10'000.0) {
    RiskLimits limits;
    limits.max_open_orders = 100;
    limits.order_rate_burst = 1000;
    limits.order_rate_per_sec = 1000;
    limits.max_notional_exposure_usd = max_notional;
    limits.max_consecutive_rejects = 100;
    return limits;
}

void testCombinedTwoLegRiskGateAndRelease() {
    RiskManager rm(testLimits(1000.0));
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine engine(binance, kraken, rm, events);

    // 100 * 6 = 600 per leg; both legs together are 1200 > 1000 cap. The old
    // gate approved only one leg's 600 and then booked 1200.
    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               100.0, 6.0);
    check(binance.placed.empty() && kraken.placed.empty(),
          "two-leg gate: over-cap combined notional dispatches neither leg");
    check(rm.openOrderCount() == 0 && rm.currentExposureUsd() == 0.0,
          "two-leg gate: rejected attempt leaves no exposure or open orders");

    // 100 * 4 = 400 per leg; combined 800 <= 1000. Both legs reserve.
    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               100.0, 4.0);
    check(binance.placed.size() == 1 && kraken.placed.size() == 1,
          "two-leg gate: under-cap attempt dispatches both legs");
    check(rm.openOrderCount() == 2, "two-leg gate: both legs tracked as open");
    check(rm.currentExposureUsd() == 800.0,
          "two-leg gate: exposure includes both legs' notional (800)");

    std::string reason;
    check(!rm.approve(300.0, &reason),
          "two-leg gate: a later order exceeding remaining 200 budget is rejected");

    const std::string buy_id = binance.placed[0].client_order_id;
    const std::string sell_id = kraken.placed[0].client_order_id;
    engine.onOrderEvent(
        OrderEvent{buy_id, ExchangeId::Binance, OrderState::Filled, 4.0, 100.0, ""});
    check(rm.openOrderCount() == 1, "two-leg gate: filled buy leg closed from open orders");
    check(rm.currentExposureUsd() == 400.0,
          "two-leg gate: closed buy leg releases its booked notional");
    engine.onOrderEvent(
        OrderEvent{sell_id, ExchangeId::Kraken, OrderState::Filled, 4.0, 100.0, ""});
    check(rm.openOrderCount() == 0 && rm.currentExposureUsd() == 0.0,
          "two-leg gate: both legs filled and closed releases all exposure");
    check(binance.placed.size() == 1 && kraken.placed.size() == 1,
          "two-leg gate: equal full fills trigger no flatten order");

    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               100.0, 4.0);
    check(binance.placed.size() == 2 && kraken.placed.size() == 2,
          "two-leg gate: capacity is reusable after a completed hedged attempt");
}

void testPartialFillFlattensOnlyExcess() {
    RiskManager rm(testLimits());
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine engine(binance, kraken, rm, events);

    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               101.0, 2.0);
    const std::string buy_id = binance.placed.at(0).client_order_id;
    const std::string sell_id = kraken.placed.at(0).client_order_id;

    // Buy fills 1.5, sell fills only 0.5. The unhedged excess is 1.0, not
    // the buy leg's full 1.5.
    engine.onOrderEvent(
        OrderEvent{buy_id, ExchangeId::Binance, OrderState::Filled, 1.5, 100.0, ""});
    engine.onOrderEvent(
        OrderEvent{sell_id, ExchangeId::Kraken, OrderState::Filled, 0.5, 101.0, ""});

    check(binance.placed.size() == 2, "partial fills: flatten dispatched on over-filled exchange");
    if (binance.placed.size() == 2) {
        const PlacedOrder& flat = binance.placed[1];
        check(flat.side == OrderSide::Sell, "partial fills: flatten side opposes original buy");
        check(flat.symbol == "BTCUSDT", "partial fills: flatten uses original symbol");
        check(flat.quantity == 1.0, "partial fills: flatten quantity is filled difference (1.0)");
    }
    check(kraken.placed.size() == 1, "partial fills: under-filled exchange gets no flatten");
    check(rm.openOrderCount() == 1,
          "partial fills: flatten order is tracked while awaiting its execution event");

    const std::string flatten_id = binance.placed.at(1).client_order_id;
    engine.onOrderEvent(
        OrderEvent{flatten_id, ExchangeId::Binance, OrderState::Filled, 1.0, 100.0, ""});
    check(rm.openOrderCount() == 0, "partial fills: filled flatten order is removed from tracking");
    check(rm.currentExposureUsd() == 0.0, "partial fills: no exposure remains after leg closure");
}

void testBothLegsPendingTimesOutAndEscalates() {
    RiskManager rm(testLimits());
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine::Config cfg;
    cfg.attempt_timeout = std::chrono::milliseconds(10);
    cfg.reconciliation_timeout = std::chrono::milliseconds(20);
    ExecutionEngine engine(binance, kraken, rm, events, cfg);

    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               101.0, 1.0);
    check(binance.placed.size() == 1 && kraken.placed.size() == 1,
          "both pending: attempt dispatched");

    // Neither leg has sent New/Ack/Fill/Reject: both acks effectively dropped.
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    engine.checkAttemptTimeouts();
    check(binance.reconciled.size() == 1 && kraken.reconciled.size() == 1,
          "both pending: after timeout both exchanges are queried directly");

    bool threw = false;
    try {
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
        engine.checkAttemptTimeouts();
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(threw, "both pending: inconclusive reconciliation escalates to RiskKillSwitch");
}

void testFlattenDispatchFailureEscalates() {
    RiskManager rm(testLimits());
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine engine(binance, kraken, rm, events);

    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               101.0, 2.0);
    const std::string buy_id = binance.placed.at(0).client_order_id;
    const std::string sell_id = kraken.placed.at(0).client_order_id;

    binance.dispatch_ok = false; // the flatten on Binance will fail to dispatch

    engine.onOrderEvent(
        OrderEvent{buy_id, ExchangeId::Binance, OrderState::Filled, 2.0, 100.0, ""});

    bool threw = false;
    try {
        engine.onOrderEvent(
            OrderEvent{sell_id, ExchangeId::Kraken, OrderState::Filled, 1.0, 101.0, ""});
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(threw, "flatten dispatch failure: escalates to RiskKillSwitch");
    check(rm.openOrderCount() == 0,
          "flatten dispatch failure: no ledger entry leaks after failed dispatch");
}

void testFlattenRejectionEscalates() {
    RiskManager rm(testLimits());
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine engine(binance, kraken, rm, events);

    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               101.0, 2.0);
    const std::string buy_id = binance.placed.at(0).client_order_id;
    const std::string sell_id = kraken.placed.at(0).client_order_id;

    engine.onOrderEvent(
        OrderEvent{buy_id, ExchangeId::Binance, OrderState::Filled, 2.0, 100.0, ""});
    engine.onOrderEvent(
        OrderEvent{sell_id, ExchangeId::Kraken, OrderState::Filled, 1.0, 101.0, ""});
    check(binance.placed.size() == 2, "flatten rejection: flatten order dispatched");

    const std::string flatten_id = binance.placed.at(1).client_order_id;
    bool threw = false;
    try {
        engine.onOrderEvent(
            OrderEvent{flatten_id, ExchangeId::Binance, OrderState::Rejected, 0.0, 0.0,
                       "insufficient balance"});
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(threw, "flatten rejection: rejected flatten escalates to RiskKillSwitch");
    check(rm.openOrderCount() == 0,
          "flatten rejection: rejected flatten is removed from risk tracking");
}

void testFlattenNoAckTimeoutEscalates() {
    RiskManager rm(testLimits());
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine::Config cfg;
    cfg.attempt_timeout = std::chrono::milliseconds(10);
    cfg.reconciliation_timeout = std::chrono::milliseconds(15);
    ExecutionEngine engine(binance, kraken, rm, events, cfg);

    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               101.0, 2.0);
    const std::string buy_id = binance.placed.at(0).client_order_id;
    const std::string sell_id = kraken.placed.at(0).client_order_id;

    engine.onOrderEvent(
        OrderEvent{buy_id, ExchangeId::Binance, OrderState::Filled, 2.0, 100.0, ""});
    engine.onOrderEvent(
        OrderEvent{sell_id, ExchangeId::Kraken, OrderState::Filled, 1.0, 101.0, ""});
    check(binance.placed.size() == 2, "flatten timeout: flatten order dispatched");

    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    engine.checkAttemptTimeouts();
    check(binance.reconciled.size() == 1,
          "flatten timeout: unresolved flatten is queried directly first");

    bool threw = false;
    try {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        engine.checkAttemptTimeouts();
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(threw, "flatten timeout: inconclusive reconciliation escalates to RiskKillSwitch");
}

void testBuyDispatchFailureSkipsSellLeg() {
    RiskManager rm(testLimits());
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine engine(binance, kraken, rm, events);

    binance.dispatch_ok = false;
    bool threw = false;
    try {
        engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD",
                                   100.0, 101.0, 1.0);
    } catch (const RiskKillSwitch&) {
        threw = true;
    }
    check(!threw, "dispatch failure: two synthetic rejects under threshold don't trip switch");
    check(kraken.place_attempts == 0,
          "dispatch failure: sell leg is not sent when the buy leg failed to dispatch");
    check(rm.openOrderCount() == 0 && rm.currentExposureUsd() == 0.0,
          "dispatch failure: risk reservations are released for both rejected legs");
}

void testSellDispatchFailureFlattensFilledBuy() {
    RiskManager rm(testLimits());
    FakeExecutionClient binance;
    FakeExecutionClient kraken;
    moodycamel::ConcurrentQueue<OrderEvent> events;
    ExecutionEngine engine(binance, kraken, rm, events);

    kraken.dispatch_ok = false;
    engine.tryExecuteArbitrage(ExchangeId::Binance, "BTCUSDT", ExchangeId::Kraken, "XBTUSD", 100.0,
                               101.0, 2.0);
    check(binance.placed.size() == 1 && kraken.placed.empty(),
          "sell dispatch failure: buy sent, sell never dispatched");
    check(rm.openOrderCount() == 1,
          "sell dispatch failure: rejected sell leg released while buy leg remains open");

    const std::string buy_id = binance.placed.at(0).client_order_id;
    engine.onOrderEvent(
        OrderEvent{buy_id, ExchangeId::Binance, OrderState::Filled, 2.0, 100.0, ""});
    check(binance.placed.size() == 2,
          "sell dispatch failure: filled lone buy leg is flattened after sell rejection");
    if (binance.placed.size() == 2) {
        check(binance.placed[1].side == OrderSide::Sell && binance.placed[1].quantity == 2.0,
              "sell dispatch failure: flatten sells the full unmatched buy quantity");
    }
}

} // namespace

int main() {
    testCombinedTwoLegRiskGateAndRelease();
    testPartialFillFlattensOnlyExcess();
    testBothLegsPendingTimesOutAndEscalates();
    testFlattenDispatchFailureEscalates();
    testFlattenRejectionEscalates();
    testFlattenNoAckTimeoutEscalates();
    testBuyDispatchFailureSkipsSellLeg();
    testSellDispatchFailureFlattensFilledBuy();

    if (g_failures > 0) {
        std::fprintf(stderr, "\n%d test(s) FAILED\n", g_failures);
        return 1;
    }
    std::printf("\nall tests passed\n");
    return 0;
}
