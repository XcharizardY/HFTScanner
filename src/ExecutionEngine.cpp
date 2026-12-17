#include "ExecutionEngine.hpp"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <utility>

namespace hft {

namespace {

bool isTerminal(OrderState state) {
    return state == OrderState::Filled || state == OrderState::Rejected ||
           state == OrderState::Canceled || state == OrderState::Expired;
}

} // namespace

ExecutionEngine::ExecutionEngine(IExecutionClient& binance_client, IExecutionClient& kraken_client,
                                  RiskManager& risk_manager,
                                  moodycamel::ConcurrentQueue<OrderEvent>& order_event_queue,
                                  Config config)
    : binance_client_(binance_client),
      kraken_client_(kraken_client),
      risk_manager_(risk_manager),
      order_event_queue_(order_event_queue),
      config_(config) {}

IExecutionClient& ExecutionEngine::clientFor(ExchangeId id) {
    return id == ExchangeId::Binance ? binance_client_ : kraken_client_;
}

void ExecutionEngine::tryExecuteArbitrage(ExchangeId buy_exchange, const std::string& buy_symbol,
                                           ExchangeId sell_exchange, const std::string& sell_symbol,
                                           double buy_price, double sell_price, double quantity) {
    const double buy_notional = buy_price * quantity;
    const double sell_notional = sell_price * quantity;
    const double total_notional = buy_notional + sell_notional;

    if (inventory_) {
        std::string reject_reason;
        if (!inventory_->approve(buy_exchange, sell_exchange, quantity, buy_notional,
                                 &reject_reason)) {
            spdlog::info("arb opportunity declined by inventory manager: {}", reject_reason);
            return;
        }
    }

    // The risk gate: both legs of one attempt are checked as a single
    // notional block (not two separate half-size approvals), since a
    // world where only one leg is risk-approved isn't a world where we
    // want to fire either -- a lone unhedged leg is exactly the outcome
    // we're trying to avoid. The block must include BOTH legs' notional:
    // the previous version approved one leg's notional but then reserved
    // two, effectively letting the cap permit twice what it stated.
    std::string reject_reason;
    if (!risk_manager_.approve(total_notional, &reject_reason)) {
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

    // Pass requested_qty so onFill()/onOrderClosed() can convert the
    // reserved notional to actual fill notional proportionally instead of
    // holding the whole reservation until the order closes.
    risk_manager_.onOrderOpened(buy_id, buy_notional, quantity);
    risk_manager_.onOrderOpened(sell_id, sell_notional, quantity);

    spdlog::warn("firing arb attempt {}: BUY {} {} @ {} on {} / SELL {} {} @ {} on {}", buy_id,
                 quantity, buy_symbol, buy_price,
                 buy_exchange == ExchangeId::Binance ? "Binance" : "Kraken", quantity, sell_symbol,
                 sell_price, sell_exchange == ExchangeId::Binance ? "Binance" : "Kraken");

    // If the buy leg couldn't even be dispatched (not connected/
    // authenticated), don't fire the sell leg at all -- sending it anyway
    // would open exactly the lone unhedged position this engine exists to
    // avoid. Synthesize Rejected immediately rather than waiting on a
    // timeout; we already know the outcome.
    const bool buy_dispatched =
        clientFor(buy_exchange).placeMarketOrder(buy_id, buy_symbol, OrderSide::Buy, quantity);
    if (!buy_dispatched) {
        onOrderEvent(OrderEvent{buy_id, buy_exchange, OrderState::Rejected, 0, 0,
                                "failed to dispatch"});
        onOrderEvent(OrderEvent{sell_id, sell_exchange, OrderState::Rejected, 0, 0,
                                "buy leg failed to dispatch; sell leg not sent"});
        return;
    }

    const bool sell_dispatched =
        clientFor(sell_exchange).placeMarketOrder(sell_id, sell_symbol, OrderSide::Sell, quantity);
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

    // Flatten orders are tracked separately from arbitrage attempts --
    // they are one-shot risk-reducing orders, not a second attempt to
    // evaluate for further legging. Handle them first so their fills and
    // failures are visible instead of falling into the "unknown
    // client_order_id" warning path.
    auto flat_it = flatten_orders_.find(ev.client_order_id);
    if (flat_it != flatten_orders_.end()) {
        FlattenOrder& flat = flat_it->second;
        flat.state = ev.state;

        if (ev.filled_qty_delta > 0.0) {
            flat.filled_qty += ev.filled_qty_delta;
            if (!std::isfinite(ev.fill_price) || ev.fill_price <= 0.0) {
                spdlog::warn("flatten order {} filled without a usable price ({})",
                             ev.client_order_id, ev.fill_price);
            }
        }

        if (isTerminal(ev.state)) {
            const bool rejected = (ev.state == OrderState::Rejected);
            flatten_orders_.erase(flat_it);
            risk_manager_.onOrderClosed(ev.client_order_id, rejected);
            if (rejected) {
                throw RiskKillSwitch("flatten order " + ev.client_order_id +
                                     " was rejected: " + ev.reject_reason);
            }
        }
        return;
    }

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

    // Convert the reservation for this fill to its actual notional. This
    // is what makes post-fill slippage visible to the exposure ceiling.
    if (ev.filled_qty_delta > 0.0) {
        risk_manager_.onFill(leg.client_order_id, ev.filled_qty_delta, ev.fill_price);
    }

    bool was_rejected = (ev.state == OrderState::Rejected);
    if (isTerminal(leg.state)) {
        risk_manager_.onOrderClosed(leg.client_order_id, was_rejected);
        // onOrderClosed() may throw RiskKillSwitch (max_consecutive_rejects)
        // -- deliberately let it propagate out of onOrderEvent() to
        // whoever's driving the event loop; that's the same "stop the
        // process" outcome the kill switch is meant to produce.
    }

    evaluateAttempt(attempt);
}

void ExecutionEngine::evaluateAttempt(Attempt& attempt) {
    const bool buy_done = isTerminal(attempt.buy_leg.state);
    const bool sell_done = isTerminal(attempt.sell_leg.state);
    if (!(buy_done && sell_done)) return;

    // Both legs are terminal. If they filled unequal quantities, only
    // the DIFFERENCE is unhedged. Flattening the over-filled leg's whole
    // filled_qty (as a previous version did) would over-trade by the
    // hedged portion and leave the position flipped the other way.
    const double buy_filled = attempt.buy_leg.filled_qty;
    const double sell_filled = attempt.sell_leg.filled_qty;
    const bool buy_has_unhedged_fill = buy_filled > 0.0 && sell_filled < buy_filled;
    const bool sell_has_unhedged_fill = sell_filled > 0.0 && buy_filled < sell_filled;

    bool flatten_failed = false;
    if (buy_has_unhedged_fill && !attempt.buy_leg.flatten_fired) {
        const double excess = buy_filled - sell_filled;
        spdlog::critical(
            "LEGGED: buy leg {} filled {} but sell leg {} only filled {} -- flattening excess "
            "{}",
            attempt.buy_leg.client_order_id, buy_filled, attempt.sell_leg.client_order_id,
            sell_filled, excess);
        flatten_failed = !flattenLeg(attempt.buy_leg, excess);
    }
    if (sell_has_unhedged_fill && !attempt.sell_leg.flatten_fired) {
        const double excess = sell_filled - buy_filled;
        spdlog::critical(
            "LEGGED: sell leg {} filled {} but buy leg {} only filled {} -- flattening excess "
            "{}",
            attempt.sell_leg.client_order_id, sell_filled, attempt.buy_leg.client_order_id,
            buy_filled, excess);
        if (!flattenLeg(attempt.sell_leg, excess)) flatten_failed = true;
    }

    // Erase unconditionally once both legs are done, whether or not a
    // flatten was needed. Flatten orders now have their own tracking in
    // flatten_orders_, so there's nothing further for this attempt object
    // to track. Capture IDs before erasing the map entry.
    const std::string buy_id = attempt.buy_leg.client_order_id;
    const std::string sell_id = attempt.sell_leg.client_order_id;
    order_to_attempt_.erase(buy_id);
    order_to_attempt_.erase(sell_id);
    attempts_.erase(buy_id);

    if (flatten_failed) {
        throw RiskKillSwitch("flatten order for arb attempt " + buy_id +
                             " could not be dispatched -- position remains exposed");
    }
}

bool ExecutionEngine::flattenLeg(Leg& leg, double quantity) {
    leg.flatten_fired = true;
    if (!(quantity > 0.0) || !std::isfinite(quantity)) {
        spdlog::critical("flatten requested for {} with invalid quantity {} -- not sending", leg.symbol,
                         quantity);
        return true;
    }

    const OrderSide opposite = (leg.side == OrderSide::Buy) ? OrderSide::Sell : OrderSide::Buy;
    const std::string flatten_id = id_gen_.next();

    FlattenOrder flat;
    flat.client_order_id = flatten_id;
    flat.exchange = leg.exchange;
    flat.symbol = leg.symbol;
    flat.side = opposite;
    flat.quantity = quantity;
    flat.state = OrderState::New;
    flat.started_at = std::chrono::steady_clock::now();
    flatten_orders_[flatten_id] = std::move(flat);

    spdlog::critical("flattening excess {} {} on {} via {} (order {})", quantity, leg.symbol,
                     leg.exchange == ExchangeId::Binance ? "Binance" : "Kraken",
                     toString(opposite), flatten_id);

    // Note: this flatten order is deliberately NOT put through
    // RiskManager::approve() -- by the time we're here, the capital is
    // already deployed (the original leg filled); the flatten is
    // reducing risk, not adding it, and gating it on the same notional
    // cap that may have just been consumed by the attempt itself could
    // block the one thing that's supposed to get us back to flat. It is
    // still tracked via onOrderOpened/onOrderClosed (at zero notional, so
    // it doesn't consume capacity or distort exposure) and via
    // flatten_orders_ so its fills and any rejection are visible.
    risk_manager_.onOrderOpened(flatten_id, 0.0);

    const bool dispatched = clientFor(leg.exchange).placeMarketOrder(flatten_id, leg.symbol,
                                                                     opposite, quantity);
    if (!dispatched) {
        spdlog::critical(
            "flatten order {} ({} {} on {}) could not be dispatched -- the unhedged position "
            "remains open; escalating",
            flatten_id, toString(opposite), quantity, leg.symbol);
        flatten_orders_.erase(flatten_id);
        risk_manager_.onOrderClosed(flatten_id, true);
        return false;
    }
    return true;
}

void ExecutionEngine::checkAttemptTimeouts() {
    std::lock_guard lock(mutex_);
    const auto now = std::chrono::steady_clock::now();

    for (auto& [id, attempt] : attempts_) {
        if (now - attempt.started_at < config_.attempt_timeout) continue;

        const bool buy_done = isTerminal(attempt.buy_leg.state);
        const bool sell_done = isTerminal(attempt.sell_leg.state);
        if (buy_done && sell_done) continue; // evaluateAttempt should have erased this

        if (!buy_done && !sell_done) {
            // A previous version skipped whenever buy_done == sell_done,
            // leaving attempts whose BOTH acks/fills were dropped stuck
            // forever: no timeout, no reconciliation, and two open-order
            // slots leaked. Reconcile both legs; if that is inconclusive,
            // escalate like the one-stuck-leg case.
            if (!attempt.reconciliation_requested) {
                spdlog::warn(
                    "attempt {} has BOTH legs unresolved after {}ms -- querying {} and {} "
                    "directly before deciding",
                    id, config_.attempt_timeout.count(), attempt.buy_leg.client_order_id,
                    attempt.sell_leg.client_order_id);
                attempt.reconciliation_requested = true;
                attempt.reconciliation_started_at = now;
                clientFor(attempt.buy_leg.exchange)
                    .queryOrderStatusAsync(attempt.buy_leg.client_order_id,
                                           attempt.buy_leg.symbol);
                clientFor(attempt.sell_leg.exchange)
                    .queryOrderStatusAsync(attempt.sell_leg.client_order_id,
                                           attempt.sell_leg.symbol);
                continue;
            }
            if (now - attempt.reconciliation_started_at < config_.reconciliation_timeout) {
                continue;
            }
            spdlog::critical(
                "attempt {} has both legs unresolved {}ms after querying both exchanges "
                "directly (buy={} sell={}) -- reconciliation did not clear this up, treating "
                "as fatal rather than guessing at an unwind",
                id, config_.reconciliation_timeout.count(), toString(attempt.buy_leg.state),
                toString(attempt.sell_leg.state));
            throw RiskKillSwitch("arb attempt " + id +
                                 " had both legs unresolved past timeout even after "
                                 "reconciliation");
        }

        Leg& stuck_leg = buy_done ? attempt.sell_leg : attempt.buy_leg;

        if (!attempt.reconciliation_requested) {
            spdlog::warn(
                "attempt {} has leg {} unresolved after {}ms -- querying {} directly before "
                "deciding (dropped ack is the common case, not a genuinely stuck order)",
                id, stuck_leg.client_order_id, config_.attempt_timeout.count(),
                stuck_leg.exchange == ExchangeId::Binance ? "Binance" : "Kraken");
            attempt.reconciliation_requested = true;
            attempt.reconciliation_started_at = now;
            clientFor(stuck_leg.exchange)
                .queryOrderStatusAsync(stuck_leg.client_order_id, stuck_leg.symbol);
            continue;
        }

        if (now - attempt.reconciliation_started_at < config_.reconciliation_timeout) {
            continue;
        }

        spdlog::critical(
            "attempt {} leg {} still unresolved {}ms after querying {} directly (buy={} "
            "sell={}) -- reconciliation did not clear this up, treating as fatal rather than "
            "guessing at an unwind",
            id, stuck_leg.client_order_id, config_.reconciliation_timeout.count(),
            stuck_leg.exchange == ExchangeId::Binance ? "Binance" : "Kraken",
            toString(attempt.buy_leg.state), toString(attempt.sell_leg.state));

        throw RiskKillSwitch("arb attempt " + id +
                             " had a leg unresolved past timeout even after reconciliation");
    }

    // A flatten that never resolves is at least as dangerous as a stuck
    // arbitrage leg; give it the same query-then-escalate treatment.
    for (auto& [id, flat] : flatten_orders_) {
        if (now - flat.started_at < config_.attempt_timeout) continue;

        if (!flat.reconciliation_requested) {
            spdlog::warn("flatten order {} ({}) unresolved after {}ms -- querying {} directly",
                         id, flat.symbol, config_.attempt_timeout.count(),
                         flat.exchange == ExchangeId::Binance ? "Binance" : "Kraken");
            flat.reconciliation_requested = true;
            flat.reconciliation_started_at = now;
            clientFor(flat.exchange).queryOrderStatusAsync(flat.client_order_id, flat.symbol);
            continue;
        }
        if (now - flat.reconciliation_started_at < config_.reconciliation_timeout) continue;

        spdlog::critical(
            "flatten order {} ({}) still unresolved {}ms after querying {} directly -- "
            "treating as fatal rather than leaving the position unhedged",
            id, flat.symbol, config_.reconciliation_timeout.count(),
            flat.exchange == ExchangeId::Binance ? "Binance" : "Kraken");
        throw RiskKillSwitch("flatten order " + id +
                             " unresolved past timeout even after reconciliation");
    }
}

} // namespace hft
