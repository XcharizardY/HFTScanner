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
    struct Config {
        // How long a leg is allowed to sit unresolved before the engine
        // queries the exchange directly, and how long it then waits for
        // that reconciliation to resolve before treating the attempt as
        // fatal. Defaults match the original constants; tests use much
        // shorter values.
        std::chrono::milliseconds attempt_timeout{2000};
        std::chrono::milliseconds reconciliation_timeout{3000};
    };

    ExecutionEngine(IExecutionClient& binance_client, IExecutionClient& kraken_client,
                     RiskManager& risk_manager,
                     moodycamel::ConcurrentQueue<OrderEvent>& order_event_queue,
                     Config config = {});

    // Called from ArbitrageEngine's thread when checkArbitrage() finds an
    // opportunity. buy_exchange/sell_exchange identify which side buys
    // and which sells; symbol_* are exchange-native symbol strings
    // (e.g. "BTCUSDT" vs "BTC/USD" -- Binance and Kraken don't share a
    // symbol format). buy_price/sell_price are the depth-weighted VWAPs
    // used for the decision; both are needed so the risk gate reserves
    // the two legs' actual combined notional rather than one leg's.
    // Does its own risk check internally; a no-op if RiskManager
    // declines. Thread-safe.
    void tryExecuteArbitrage(ExchangeId buy_exchange, const std::string& buy_symbol,
                              ExchangeId sell_exchange, const std::string& sell_symbol,
                              double buy_price, double sell_price, double quantity);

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
        // reconciliation query for the stuck leg(s), so repeated ticks of
        // the strategy loop don't refire the same query over and over
        // while we're waiting on its (async) result.
        bool reconciliation_requested = false;
        std::chrono::steady_clock::time_point reconciliation_started_at{};
    };

    // A flatten order is a one-shot risk-reducing market order, but it is
    // still an order: it needs its own lifecycle tracking so a rejected or
    // silently dropped flatten can't disappear behind an "unknown
    // client_order_id" warning while the original position stays open.
    struct FlattenOrder {
        std::string client_order_id;
        ExchangeId exchange;
        std::string symbol;
        OrderSide side;
        double quantity = 0.0;
        double filled_qty = 0.0;
        OrderState state = OrderState::New;
        std::chrono::steady_clock::time_point started_at;
        bool reconciliation_requested = false;
        std::chrono::steady_clock::time_point reconciliation_started_at{};
    };

    IExecutionClient& clientFor(ExchangeId id);
    // Flattens exactly `quantity` (the unhedged excess, not the whole
    // filled leg). Returns false if the order could not even be
    // dispatched; the caller escalates that to the kill switch.
    bool flattenLeg(Leg& leg, double quantity);
    void evaluateAttempt(Attempt& attempt);

    IExecutionClient& binance_client_;
    IExecutionClient& kraken_client_;
    RiskManager& risk_manager_;
    moodycamel::ConcurrentQueue<OrderEvent>& order_event_queue_;
    ClientOrderIdGenerator id_gen_;
    InventoryManager* inventory_ = nullptr;
    Config config_;

    mutable std::mutex mutex_;
    // client_order_id -> attempt it belongs to, for O(1) lookup from
    // onOrderEvent(). Attempts are keyed by the buy leg's order id.
    std::unordered_map<std::string, std::string> order_to_attempt_;
    std::unordered_map<std::string, Attempt> attempts_;
    std::unordered_map<std::string, FlattenOrder> flatten_orders_;
};

} // namespace hft
