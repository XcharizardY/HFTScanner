#pragma once

#include <string>

#include "OrderTypes.hpp"

namespace hft {

// Execution report pushed from a private (authenticated) exchange
// WebSocket connection back to ExecutionEngine. Mirrors the
// MarketEvent/ArbitrageEngine pattern: network threads never touch
// shared order state directly, only ExecutionEngine's own thread does,
// after popping these off a queue.
struct OrderEvent {
    std::string client_order_id;
    ExchangeId exchange = ExchangeId::Binance; // producers always overwrite
    OrderState state = OrderState::New;

    // Incremental fill this specific event represents (0 for a pure
    // state-change event like Rejected/Acknowledged with no fill).
    double filled_qty_delta = 0.0;
    double fill_price = 0.0;

    std::string reject_reason; // valid when state == Rejected
};

} // namespace hft
