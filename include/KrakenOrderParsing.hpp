#pragma once

#include <optional>
#include <simdjson.h>
#include <string>
#include <string_view>
#include <vector>

#include "OrderTypes.hpp"

namespace hft {

// Kraken v2 executions-channel / add_order order_status values -> OrderState.
OrderState mapKrakenExecutionStatus(std::string_view status);

// --- Request builders -------------------------------------------------
// Pure functions returning the exact JSON text KrakenExecutionClient sends
// over the authenticated WS channel or signed REST calls. Extracted so
// the request SHAPE (field names, types, values) can be verified without
// a live connection -- Kraken's execution path has had zero live
// validation as of this writing, unlike Binance's (which caught two real
// bugs -- scientific-notation quantity formatting, and string-typed
// response fields parsed as numbers -- specifically by being exercised
// against a real testnet run). This module is the closest available
// substitute given no Kraken Spot sandbox exists.
std::string buildKrakenAddOrderJson(uint32_t userref, const std::string& client_order_id,
                                     const std::string& symbol, OrderSide side, double quantity,
                                     const std::string& token);
std::string buildKrakenCancelOrderJson(uint32_t userref, const std::string& token);

// --- Response parsers ---------------------------------------------------
// Each takes the raw JSON text of a WS message or REST response body and
// does its own independent parse -- no shared/forward-only-iteration
// concerns between them, and each is directly fixture-testable.

struct KrakenAddOrderResult {
    uint32_t userref = 0;
    bool success = false;
    std::string error; // valid when !success
};
// Returns nullopt if `payload` isn't an add_order response at all (caller
// should try other message handlers), or if no order_userref could be
// extracted from it (nothing to correlate against, regardless of
// success/failure).
std::optional<KrakenAddOrderResult> parseKrakenAddOrderResponse(std::string_view payload);

struct KrakenExecutionUpdate {
    uint32_t userref = 0;
    OrderState state = OrderState::Unknown;
    double last_qty = 0.0;
    double last_price = 0.0;
};
// A single executions-channel message can carry multiple order updates in
// its "data" array. Returns an empty vector if `payload` isn't an
// executions-channel message, or if none of its entries had a
// recognizable (order_userref present, order_status mapped) update.
std::vector<KrakenExecutionUpdate> parseKrakenExecutionsMessage(std::string_view payload);

// True if an OpenOrders response (already filtered server-side by
// userref, per the REST call's query params) shows at least one open
// order -- i.e. the object at result.open is non-empty.
bool krakenOpenOrdersHasAnyOrder(std::string_view response_body);

struct KrakenClosedOrderResult {
    std::string status;
    double vol_exec = 0.0;
    double price = 0.0;
};
// Looks up the (at most one, given a userref-filtered query) order in a
// ClosedOrders response. Returns nullopt if result.closed is empty.
std::optional<KrakenClosedOrderResult> findKrakenClosedOrder(std::string_view response_body);

// Extracts the WS trading token from a GetWebSocketsToken response.
// Returns an empty string on any error (Kraken's "error" array is
// non-empty) or missing-token condition.
std::string parseKrakenWsToken(std::string_view response_body);

struct KrakenBalancePair {
    double base_available = 0.0;
    double quote_available = 0.0;
};
// Parses a Balance response for two specific assets, handling Kraken's
// legacy asset code aliasing (XXBT/XBT for BTC, ZUSD for USD). Returns
// nullopt if either requested asset wasn't found in the response.
std::optional<KrakenBalancePair> parseKrakenBalancePair(std::string_view response_body,
                                                         const std::string& base_asset,
                                                         const std::string& quote_asset);

} // namespace hft
