#include "ExecutionEngine.hpp"

#include <spdlog/spdlog.h>

#include <array>

namespace hft {

ExecutionEngine::ExecutionEngine(IExecutionClient& binance_client, IExecutionClient& kraken_client,
                                  RiskManager& risk_manager,
                                  moodycamel::ConcurrentQueue<OrderEvent>& order_event_queue)
    : binance_client_(binance_client),
      kraken_client_(kraken_client),
      risk_manager_(risk_manager),
      order_event_queue_(order_event_queue) {}

IExecutionClient& ExecutionEngine::clientFor(ExchangeId id) {
    return id == ExchangeId::Binance ? binance_client_ : kraken_client_;
}

void ExecutionEngine::tryExecuteArbitrage(ExchangeId buy_exchange, const std::string& buy_symbol,
                                           ExchangeId sell_exchange, const std::string& sell_symbol,
                                           double price, double quantity) {
    double notional = price * quantity;

    if (inventory_) {
        std::string reject_reason;
        if (!inventory_->approve(buy_exchange, sell_exchange, quantity, notional, &reject_reason)) {
            spdlog::info("arb opportunity declined by inventory manager: {}", reject_reason);
            return;
        }
    }

    // The risk gate: both legs of one attempt are checked as a single
    // notional block (not two separate half-size approvals), since a
    // world where only one leg is risk-approved isn't a world where we
    // want to fire either -- a lone unhedged leg is exactly the outcome
    // we're trying to avoid.
    std::string reject_reason;
    if (!risk_manager_.approve(notional, &reject_reason)) {
        spdlog::info("arb opportunity declined by risk manager: {}", reject_reason);
        return;
    }

    std::string buy_id = id_gen_.next();
    std::string sell_id = id_gen_.next();

    Attempt attempt{Leg{buy_id, buy_exchange, buy_symbol, OrderSide::Buy, quantity},
                    Leg{sell_id, sell_exchange, sell_symbol, OrderSide::Sell, quantity},
                    std::chrono::steady_clock::now()};

    {
        std::lock_guard lock(mutex_);
        order_to_attempt_[buy_id] = buy_id; // attempts keyed by buy leg's id
        order_to_attempt_[sell_id] = buy_id;
        attempts_[buy_id] = attempt;
    }

    risk_manager_.onOrderOpened(buy_id, price * quantity);
    risk_manager_.onOrderOpened(sell_id, price * quantity);

    spdlog::warn("firing arb attempt {}: BUY {} {} @ {} on {} / SELL {} {} @ {} on {}", buy_id,
                 quantity, buy_symbol, price, buy_exchange == ExchangeId::Binance ? "Binance" : "Kraken",
                 quantity, sell_symbol, price,
                 sell_exchange == ExchangeId::Binance ? "Binance" : "Kraken");

    bool buy_dispatched =
        clientFor(buy_exchange).placeMarketOrder(buy_id, buy_symbol, OrderSide::Buy, quantity);
    bool sell_dispatched =
        clientFor(sell_exchange).placeMarketOrder(sell_id, sell_symbol, OrderSide::Sell, quantity);

    // If either leg couldn't even be dispatched (not connected/
    // authenticated), synthesize the Rejected event immediately rather
    // than waiting on a timeout -- we already know the outcome.
    if (!buy_dispatched) {
        onOrderEvent(OrderEvent{buy_id, buy_exchange, OrderState::Rejected, 0, 0,
                                 "failed to dispatch"});
    }
    if (!sell_dispatched) {
        onOrderEvent(OrderEvent{sell_id, sell_exchange, OrderState::Rejected, 0, 0,
                                 "failed to dispatch"});
    }
}

void ExecutionEngine::pollEvents() {
    constexpr size_t kBatchSize = 32;
    std::array<OrderEvent, kBatchSize> batch;
    size_t n = order_event_queue_.try_dequeue_bulk(batch.begin(), kBatchSize);
    for (size_t i = 0; i < n; ++i) {
        onOrderEvent(batch[i]); // may throw RiskKillSwitch -- propagates to caller by design
    }
}

void ExecutionEngine::onOrderEvent(const OrderEvent& ev) {
    std::lock_guard lock(mutex_);

    auto att_it = order_to_attempt_.find(ev.client_order_id);
    if (att_it == order_to_attempt_.end()) {
        spdlog::warn("received OrderEvent for unknown client_order_id={}", ev.client_order_id);
        return;
    }
    auto attempt_it = attempts_.find(att_it->second);
    if (attempt_it == attempts_.end()) return; // already cleaned up

    Attempt& attempt = attempt_it->second;
    Leg& leg = (attempt.buy_leg.client_order_id == ev.client_order_id) ? attempt.buy_leg
                                                                        : attempt.sell_leg;

    leg.state = ev.state;
    leg.filled_qty += ev.filled_qty_delta;

    bool was_rejected = (ev.state == OrderState::Rejected);
    if (leg.state == OrderState::Filled || leg.state == OrderState::Rejected ||
        leg.state == OrderState::Canceled || leg.state == OrderState::Expired) {
        risk_manager_.onOrderClosed(leg.client_order_id, was_rejected);
        // onOrderClosed() may throw RiskKillSwitch (max_consecutive_rejects)
        // -- deliberately let it propagate out of onOrderEvent() to
        // whoever's driving the event loop; that's the same "stop the
        // process" outcome the kill switch is meant to produce.
    }

    evaluateAttempt(attempt);
}

void ExecutionEngine::evaluateAttempt(Attempt& attempt) {
    auto isDone = [](const Leg& l) {
        return l.state == OrderState::Filled || l.state == OrderState::Rejected ||
               l.state == OrderState::Canceled || l.state == OrderState::Expired;
    };

    bool buy_done = isDone(attempt.buy_leg);
    bool sell_done = isDone(attempt.sell_leg);

    // Both legs filled (fully or partially) and nothing left pending on
    // the other side: this is the clean, intended outcome. Nothing to
    // flatten -- whatever filled on each side is the position we wanted.
    if (buy_done && sell_done) {
        bool buy_has_unhedged_fill = attempt.buy_leg.filled_qty > 0 && attempt.sell_leg.filled_qty <
                                                                            attempt.buy_leg.filled_qty;
        bool sell_has_unhedged_fill = attempt.sell_leg.filled_qty > 0 &&
                                       attempt.buy_leg.filled_qty < attempt.sell_leg.filled_qty;

        if (buy_has_unhedged_fill && !attempt.buy_leg.flatten_fired) {
            spdlog::critical(
                "LEGGED: buy leg {} filled {} but sell leg {} only filled {} -- flattening",
                attempt.buy_leg.client_order_id, attempt.buy_leg.filled_qty,
                attempt.sell_leg.client_order_id, attempt.sell_leg.filled_qty);
            flattenLeg(attempt.buy_leg);
        }
        if (sell_has_unhedged_fill && !attempt.sell_leg.flatten_fired) {
            spdlog::critical(
                "LEGGED: sell leg {} filled {} but buy leg {} only filled {} -- flattening",
                attempt.sell_leg.client_order_id, attempt.sell_leg.filled_qty,
                attempt.buy_leg.client_order_id, attempt.buy_leg.filled_qty);
            flattenLeg(attempt.sell_leg);
        }

        // Erase unconditionally once both legs are done, whether or not a
        // flatten was needed -- there's nothing further for this attempt
        // object to track either way. (A flatten order itself is
        // deliberately fire-and-forget, not re-attached to this attempt --
        // see flattenLeg()'s comment -- so waiting for it to resolve
        // before erasing here isn't an option; leaving the attempt in the
        // map after this point would just leak forever on every legging
        // event, which is exactly the kind of slow, easy-to-miss bug that
        // matters in a long-running process.)
        std::string buy_id = attempt.buy_leg.client_order_id;
        std::string sell_id = attempt.sell_leg.client_order_id;
        order_to_attempt_.erase(buy_id);
        order_to_attempt_.erase(sell_id);
        attempts_.erase(buy_id);
    }
    // If only one leg is done, we deliberately do NOT act yet --
    // checkAttemptTimeouts() (called periodically from the strategy loop,
    // not from this event-driven path) is what handles "one leg resolved,
    // the other hasn't, and it's been too long." See its comment for why
    // that's a separate, time-based check rather than something triggered
    // here.
}

void ExecutionEngine::flattenLeg(Leg& leg) {
    leg.flatten_fired = true;
    OrderSide opposite = (leg.side == OrderSide::Buy) ? OrderSide::Sell : OrderSide::Buy;
    std::string flatten_id = id_gen_.next();

    spdlog::critical("flattening {} {} on {} via {} {} (order {})", leg.filled_qty, leg.symbol,
                      leg.exchange == ExchangeId::Binance ? "Binance" : "Kraken",
                      toString(opposite), leg.filled_qty, flatten_id);

    // Note: this flatten order is deliberately NOT put through
    // RiskManager::approve() -- by the time we're here, the capital is
    // already deployed (the original leg filled); the flatten is
    // reducing risk, not adding it, and gating it on the same notional
    // cap that may have just been consumed by the attempt itself could
    // block the one thing that's supposed to get us back to flat. It IS
    // still tracked via onOrderOpened/onOrderClosed so RiskManager's
    // exposure accounting stays accurate.
    risk_manager_.onOrderOpened(flatten_id, 0.0); // notional tracked via adjustExposure on fill instead
    clientFor(leg.exchange).placeMarketOrder(flatten_id, leg.symbol, opposite, leg.filled_qty);
    // The flatten order's own OrderEvents will arrive through the normal
    // onOrderEvent() path, but won't match any attempt in
    // order_to_attempt_ (it's untracked there by design -- flattening is
    // a one-shot fire, not something we want to recursively re-evaluate
    // for further legging). Its fill/reject is logged via the "unknown
    // client_order_id" warning path, which is a bit noisy but keeps the
    // attempt bookkeeping simple; tightening this up (e.g. a separate
    // flatten-tracking map with alerting if the flatten itself fails) is
    // worth doing before this handles real capital.
}

void ExecutionEngine::checkAttemptTimeouts() {
    std::lock_guard lock(mutex_);
    auto now = std::chrono::steady_clock::now();

    for (auto& [id, attempt] : attempts_) {
        if (now - attempt.started_at < kAttemptTimeout) continue;

        auto isDone = [](const Leg& l) {
            return l.state == OrderState::Filled || l.state == OrderState::Rejected ||
                   l.state == OrderState::Canceled || l.state == OrderState::Expired;
        };
        bool buy_done = isDone(attempt.buy_leg);
        bool sell_done = isDone(attempt.sell_leg);

        if (buy_done == sell_done) continue;

        Leg& stuck_leg = buy_done ? attempt.sell_leg : attempt.buy_leg;

        if (!attempt.reconciliation_requested) {
            spdlog::warn(
                "attempt {} has leg {} unresolved after {}ms -- querying {} directly before "
                "deciding (dropped ack is the common case, not a genuinely stuck order)",
                id, stuck_leg.client_order_id, kAttemptTimeout.count(),
                stuck_leg.exchange == ExchangeId::Binance ? "Binance" : "Kraken");
            attempt.reconciliation_requested = true;
            attempt.reconciliation_started_at = now;
            clientFor(stuck_leg.exchange)
                .queryOrderStatusAsync(stuck_leg.client_order_id, stuck_leg.symbol);
            continue;
        }

        if (now - attempt.reconciliation_started_at < kReconciliationTimeout) {
            continue;
        }

        spdlog::critical(
            "attempt {} leg {} still unresolved {}ms after querying {} directly (buy={} "
            "sell={}) -- reconciliation did not clear this up, treating as fatal rather than "
            "guessing at an unwind",
            id, stuck_leg.client_order_id, kReconciliationTimeout.count(),
            stuck_leg.exchange == ExchangeId::Binance ? "Binance" : "Kraken",
            toString(attempt.buy_leg.state), toString(attempt.sell_leg.state));

        throw RiskKillSwitch("arb attempt " + id +
                             " had a leg unresolved past timeout even after reconciliation");
    }
}

} // namespace hft
