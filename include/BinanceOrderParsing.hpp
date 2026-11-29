#pragma once

#include <simdjson.h>
#include <string_view>

#include "FastParse.hpp"
#include "OrderTypes.hpp"

namespace hft {

// Maps Binance's order status strings to OrderState. Shared by
// BinanceExecutionClient's order.place response handler and its
// GET /api/v3/order reconciliation path -- both see the same status
// vocabulary.
OrderState mapBinanceOrderStatus(std::string_view status);

// True only for the documented "order does not exist" error code returned
// by GET /api/v3/order. Any other non-200 response (invalid API key,
// rate limit, 5xx, etc.) is inconclusive about whether the order exists
// and must NOT be treated as "never received" -- doing so would make the
// reconciliation path lie about a live order's state.
inline bool binanceOrderDoesNotExist(int64_t code) noexcept { return code == -2013; }

struct BinanceOrderFill {
    OrderState state = OrderState::Unknown;
    double executed_qty = 0.0;
    double avg_price = 0.0;
};

// Core extraction logic, templated over any simdjson::ondemand type that
// supports operator[] field access (ondemand::document, ondemand::value,
// ondemand::object all qualify) -- this is what lets the WS order.place
// path (fields nested under "result") and the REST GET /api/v3/order path
// (fields at the top level) share one implementation instead of two
// copies that can silently drift apart, which is exactly how this bug
// happened the first time: the same fix had to be applied in two places.
//
// IMPORTANT: executedQty and cummulativeQuoteQty are JSON STRINGS in
// Binance's responses (e.g. "0.00010000"), not numbers -- confirmed
// against Binance's own documented example responses. Reading them
// directly as JSON numbers via simdjson's .get(double&) fails silently
// (wrong type, no exception, value just stays at its default 0.0). That
// produced a live, confirmed bug: real testnet fills came back as
// "Filled, filled_qty_delta=0, fill_price=0" -- correct status, silently
// wrong fill data, invisible to RiskManager/InventoryManager/legging
// detection, all of which trust filled_qty_delta. See
// tests/binance_order_parsing_test.cpp for the regression coverage,
// including a fixture built from the actual testnet response that
// exposed this.
template <typename JsonValue>
inline BinanceOrderFill extractBinanceOrderFillFields(JsonValue&& v) {
    BinanceOrderFill fill;

    std::string_view status_str;
    v["status"].get(status_str);
    fill.state = mapBinanceOrderStatus(status_str);

    std::string_view executed_qty_str;
    v["executedQty"].get(executed_qty_str);
    fill.executed_qty = parseDouble(executed_qty_str);

    std::string_view cumm_quote_str;
    v["cummulativeQuoteQty"].get(cumm_quote_str);
    double cumm_quote = parseDouble(cumm_quote_str);

    fill.avg_price = (fill.executed_qty > 0.0) ? cumm_quote / fill.executed_qty : 0.0;
    return fill;
}

// Convenience non-template entry point for the common case: the raw JSON
// text of an object whose fields (status/executedQty/cummulativeQuoteQty)
// are at the top level -- this is exactly what GET /api/v3/order returns,
// and is also the easy shape to build test fixtures for. Does its own
// independent parse. For the WS order.place case, where these fields are
// nested under "result", call extractBinanceOrderFillFields() directly
// on the already-navigated result value instead (see
// BinanceExecutionClient::parseMessage()).
BinanceOrderFill parseBinanceOrderFill(std::string_view json_body);

} // namespace hft
