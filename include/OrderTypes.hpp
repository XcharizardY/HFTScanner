#pragma once

#include <atomic>
#include <cstdint>
#include <string>

#include "MarketEvent.hpp" // for ExchangeId

namespace hft {

// Direction of an order, as distinct from the book-side Side enum in
// MarketEvent.hpp (Bid/Ask describe a price level; Buy/Sell describe an
// order). Keeping them separate avoids the easy-to-make mistake of
// confusing "top of book side" with "which way I'm trading."
enum class OrderSide : uint8_t { Buy, Sell };

enum class OrderState : uint8_t {
    New,             // sent, no ack yet
    Acknowledged,    // exchange accepted it, resting or already routed to match
    PartiallyFilled,
    Filled,
    Rejected,
    Canceled,
    Expired,
    Unknown          // client-side timeout / connection loss before an ack -- see note below
};

inline const char* toString(OrderState s) {
    switch (s) {
        case OrderState::New: return "New";
        case OrderState::Acknowledged: return "Acknowledged";
        case OrderState::PartiallyFilled: return "PartiallyFilled";
        case OrderState::Filled: return "Filled";
        case OrderState::Rejected: return "Rejected";
        case OrderState::Canceled: return "Canceled";
        case OrderState::Expired: return "Expired";
        case OrderState::Unknown: return "Unknown";
    }
    return "?";
}

inline const char* toString(OrderSide s) { return s == OrderSide::Buy ? "Buy" : "Sell"; }

// A single order tracked through its lifecycle. Created client-side the
// moment ExecutionEngine decides to fire, before any network round trip
// -- the client_order_id is what lets us match up an async
// ack/fill/reject to the order that caused it.
struct Order {
    std::string client_order_id;
    ExchangeId exchange = ExchangeId::Binance; // callers always set this explicitly
    OrderSide side = OrderSide::Buy;           // ditto -- value-init avoids indeterminate reads
    std::string symbol;
    double requested_qty = 0.0;
    double filled_qty = 0.0;
    double avg_fill_price = 0.0;
    OrderState state = OrderState::New;

    bool isTerminal() const {
        return state == OrderState::Filled || state == OrderState::Rejected ||
               state == OrderState::Canceled || state == OrderState::Expired;
    }
};

// Generates unique client order IDs: <process-start-epoch-ms>-<counter>.
// Uniqueness across process restarts matters because a stale ID from a
// previous run showing up in a late exchange response should never be
// mistaken for a current order.
class ClientOrderIdGenerator {
public:
    ClientOrderIdGenerator();
    std::string next();

private:
    uint64_t process_start_ms_;
    std::atomic<uint64_t> counter_{0};
};

} // namespace hft
