#include "InventoryManager.hpp"

namespace hft {

InventoryManager::InventoryManager(double minimum_remaining_fraction)
    : minimum_remaining_fraction_(minimum_remaining_fraction) {}

InventoryManager::State& InventoryManager::stateFor(ExchangeId exchange) {
    return exchange == ExchangeId::Binance ? binance_ : kraken_;
}

const InventoryManager::State& InventoryManager::stateFor(ExchangeId exchange) const {
    return exchange == ExchangeId::Binance ? binance_ : kraken_;
}

void InventoryManager::update(ExchangeId exchange, VenueBalance balance) {
    std::lock_guard lock(mutex_);
    State& state = stateFor(exchange);
    state.current = balance;
    if (!state.initialized) {
        state.initial_base = balance.base_available;
        state.initial_quote = balance.quote_available;
        state.initialized = true;
    }
}

bool InventoryManager::ready() const {
    std::lock_guard lock(mutex_);
    return binance_.initialized && kraken_.initialized;
}

bool InventoryManager::approve(ExchangeId buy_exchange, ExchangeId sell_exchange, double quantity,
                               double buy_notional, std::string* reject_reason) const {
    std::lock_guard lock(mutex_);
    const State& buy = stateFor(buy_exchange);
    const State& sell = stateFor(sell_exchange);
    const auto fail = [&](const char* reason) {
        if (reject_reason) *reject_reason = reason;
        return false;
    };
    if (!buy.initialized || !sell.initialized) return fail("inventory reconciliation not ready");
    if (buy.current.quote_available < buy_notional) return fail("insufficient quote inventory");
    if (sell.current.base_available < quantity) return fail("insufficient base inventory");
    if (buy.current.quote_available - buy_notional <
        buy.initial_quote * minimum_remaining_fraction_) {
        return fail("buy venue quote inventory would cross safety floor");
    }
    if (sell.current.base_available - quantity < sell.initial_base * minimum_remaining_fraction_) {
        return fail("sell venue base inventory would cross safety floor");
    }
    return true;
}

} // namespace hft
