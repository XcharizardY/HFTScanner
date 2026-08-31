#pragma once

#include <atomic>
#include <chrono>
#include <concurrentqueue.h>
#include <mutex>
#include <string>
#include <unordered_map>

#include "IExecutionClient.hpp"
#include "InventoryManager.hpp"
#include "OrderEvent.hpp"
#include "OrderTypes.hpp"
#include "RiskManager.hpp"

namespace hft {

// Orchestrates the "fire two legs, track them, don't end up legged"
// lifecycle described in the architecture doc. Owns the RiskManager (the
// one gate every order must pass) and a map of in-flight orders/attempts.
//
// Deliberately conservative on the hardest part -- see the big comment on
// checkAttemptTimeouts() below for why this does NOT try to be clever
// about auto-unwinding a leg that's merely slow to resolve.
class ExecutionEngine {
public:
    ExecutionEngine(IExecutionClient& binance_client, IExecutionClient& kraken_client,
                     RiskManager& risk_manager,
                     moodycamel::ConcurrentQueue<OrderEvent>& order_event_queue);

    // Called from ArbitrageEngine's thread when checkArbitrage() finds an
    // opportunity. buy_exchange/sell_exchange identify which side buys
    // and which sells; symbol_* are exchange-native symbol strings
    // (e.g. "BTCUSDT" vs "BTC/USD" -- Binance and Kraken don't share a
    // symbol format). Does its own risk check internally; a no-op if
    // RiskManager declines. Thread-safe.
    void tryExecuteArbitrage(ExchangeId buy_exchange, const std::string& buy_symbol,
                              ExchangeId sell_exchange, const std::string& sell_symbol,
                              double price, double quantity);

    // Feed a private-WS execution report in directly. Thread-safe.
    void onOrderEvent(const OrderEvent& ev);
    void attachInventoryManager(InventoryManager* inventory) { inventory_ = inventory; }

    // Drains whatever's currently on order_event_queue_ and applies each
    // via onOrderEvent(). Call this periodically from whichever thread is
    // driving the overall loop (ArbitrageEngine::run() does, alongside
    // checkAttemptTimeouts()) -- this is what actually connects
    // BinanceExecutionClient/KrakenExecutionClient's pushed OrderEvents
    // to attempt tracking; without calling this, fills/rejects would sit
    // in the queue unread.
    void pollEvents();

    // Call periodically (e.g. once per ArbitrageEngine loop tick) to
    // check for attempts stuck longer than kAttemptTimeout. See the
    // comment on the implementation for what "stuck" triggers.
    void checkAttemptTimeouts();

private:
    struct Leg {
        std::string client_order_id;
        ExchangeId exchange;
        std::string symbol;
        OrderSide side;
        double requested_qty;
        double filled_qty = 0.0;
        OrderState state = OrderState::New;
        bool flatten_fired = false;
    };

    struct Attempt {
        Leg buy_leg;
        Leg sell_leg;
        std::chrono::steady_clock::time_point started_at;

        // Set once checkAttemptTimeouts() has kicked off a REST
        // reconciliation query for the stuck leg, so repeated ticks of
        // the strategy loop don't refire the same query over and over
        // while we're waiting on its (async) result.
        bool reconciliation_requested = false;
        std::chrono::steady_clock::time_point reconciliation_started_at{};
    };

    // How long a leg is allowed to sit unresolved (not Filled/Rejected/
    // Canceled/Expired) before ExecutionEngine queries the exchange
    // directly via IExecutionClient::queryOrderStatusAsync() to find out
    // whether the WS ack/fill was simply dropped (the common case) rather
    // than assuming the worst immediately.
    static constexpr std::chrono::milliseconds kAttemptTimeout{2000};

    // Bound on how long we'll wait for that reconciliation query itself
    // to resolve (it runs on a background thread and reports back through
    // the normal OrderEvent queue -- see queryOrderStatusAsync()'s
    // contract) before giving up and treating the whole attempt as fatal.
    // This is the backstop for "the reconciliation query itself failed or
    // was inconclusive" -- see each client's queryOrderStatusAsync() for
    // the cases that leave this to expire rather than resolving.
    static constexpr std::chrono::milliseconds kReconciliationTimeout{3000};

    IExecutionClient& clientFor(ExchangeId id);
    void flattenLeg(Leg& leg);
    void evaluateAttempt(Attempt& attempt);

    IExecutionClient& binance_client_;
    IExecutionClient& kraken_client_;
    RiskManager& risk_manager_;
    moodycamel::ConcurrentQueue<OrderEvent>& order_event_queue_;
    ClientOrderIdGenerator id_gen_;
    InventoryManager* inventory_ = nullptr;

    mutable std::mutex mutex_;
    // client_order_id -> attempt it belongs to, for O(1) lookup from
    // onOrderEvent(). Attempts are keyed by the buy leg's order id.
    std::unordered_map<std::string, std::string> order_to_attempt_;
    std::unordered_map<std::string, Attempt> attempts_;
};

} // namespace hft
