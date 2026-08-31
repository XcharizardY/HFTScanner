#pragma once

#include <atomic>
#include <chrono>
#include <mutex>
#include <string>

#include "MarketEvent.hpp"

namespace hft {

struct VenueBalance {
    double base_available = 0.0;
    double quote_available = 0.0;
    std::chrono::steady_clock::time_point observed_at{};
};

// Fails closed until both venues have been reconciled. It protects the
// exchange-local inventory needed for a two-leg trade, not global mark-to-
// market exposure (RiskManager owns that separate concern).
class InventoryManager {
public:
    explicit InventoryManager(double minimum_remaining_fraction = 0.15);

    void update(ExchangeId exchange, VenueBalance balance);
    bool approve(ExchangeId buy_exchange, ExchangeId sell_exchange, double quantity,
                 double buy_notional, std::string* reject_reason = nullptr) const;
    bool ready() const;

private:
    struct State {
        VenueBalance current;
        double initial_base = 0.0;
        double initial_quote = 0.0;
        bool initialized = false;
    };

    State& stateFor(ExchangeId exchange);
    const State& stateFor(ExchangeId exchange) const;

    double minimum_remaining_fraction_;
    mutable std::mutex mutex_;
    State binance_;
    State kraken_;
};

} // namespace hft
