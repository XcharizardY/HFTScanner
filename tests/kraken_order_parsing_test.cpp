// Regression / fixture tests for Kraken's execution-path request building
// and response parsing -- built specifically because no Kraken Spot
// sandbox exists (their only demo environment, demo-futures.kraken.com,
// is Futures-only, a different product). Fixtures here are constructed
// from Kraken's documented v2 WebSocket API and REST schemas as verified
// during development, NOT from a live connection -- this is the closest
// substitute available, not a replacement for eventually validating
// against either a live (small, tightly risk-limited) order or a real
// response captured from one.
#include "KrakenOrderParsing.hpp"

#include <cmath>
#include <cstdio>
#include <string>

using namespace hft;

namespace {

int g_failures = 0;

void check(bool cond, const char* what) {
    if (!cond) {
        std::fprintf(stderr, "FAILED: %s\n", what);
        ++g_failures;
    } else {
        std::printf("ok: %s\n", what);
    }
}

void checkNear(double actual, double expected, double tol, const char* what) {
    check(std::abs(actual - expected) < tol, what);
}

// --- 1. Status mapping, in isolation ---------------------------------------
void testStatusMapping() {
    check(mapKrakenExecutionStatus("new") == OrderState::Acknowledged, "status: new -> Acknowledged");
    check(mapKrakenExecutionStatus("pending_new") == OrderState::Acknowledged,
          "status: pending_new -> Acknowledged");
    check(mapKrakenExecutionStatus("partially_filled") == OrderState::PartiallyFilled,
          "status: partially_filled -> PartiallyFilled");
    check(mapKrakenExecutionStatus("filled") == OrderState::Filled, "status: filled -> Filled");
    check(mapKrakenExecutionStatus("rejected") == OrderState::Rejected, "status: rejected -> Rejected");
    check(mapKrakenExecutionStatus("canceled") == OrderState::Canceled, "status: canceled -> Canceled");
    check(mapKrakenExecutionStatus("expired") == OrderState::Expired, "status: expired -> Expired");
    check(mapKrakenExecutionStatus("something_kraken_adds_later") == OrderState::Unknown,
          "status: unrecognized string -> Unknown, not a crash");
}

// --- 2. Request building ----------------------------------------------------
// Verifies field names/types match Kraken's documented add_order/
// cancel_order shapes -- e.g. order_userref must be a bare JSON integer,
// not a string (a real bug caught earlier in this project: Kraken's
// userref is a 32-bit integer, cl_ord_id is the separate string field).
void testBuildAddOrderJson() {
    std::string json = buildKrakenAddOrderJson(42, "hft-123", "BTC/USD", OrderSide::Buy, 0.0001,
                                                "test-token-abc");
    check(json.find(R"("order_userref":42,)") != std::string::npos,
          "add_order request: order_userref is a bare integer, not quoted");
    check(json.find(R"("cl_ord_id":"hft-123")") != std::string::npos,
          "add_order request: cl_ord_id carries our string client_order_id");
    check(json.find(R"("side":"buy")") != std::string::npos,
          "add_order request: side is lowercase per Kraken's convention");
    check(json.find(R"("order_type":"market")") != std::string::npos,
          "add_order request: order_type is market");
    check(json.find(R"("symbol":"BTC/USD")") != std::string::npos,
          "add_order request: symbol passed through unchanged");
    check(json.find(R"("token":"test-token-abc")") != std::string::npos,
          "add_order request: token included for authentication");

    std::string sell_json = buildKrakenAddOrderJson(1, "hft-1", "BTC/USD", OrderSide::Sell, 1.0, "t");
    check(sell_json.find(R"("side":"sell")") != std::string::npos,
          "add_order request: sell side maps correctly");
}

void testBuildCancelOrderJson() {
    std::string json = buildKrakenCancelOrderJson(99, "test-token-abc");
    check(json.find(R"("order_userref":[99])") != std::string::npos,
          "cancel_order request: order_userref is a bare-integer array");
    check(json.find(R"("token":"test-token-abc")") != std::string::npos,
          "cancel_order request: token included");
    check(json.find("cancel_order") != std::string::npos, "cancel_order request: correct method name");
}

// --- 3. add_order response parsing ------------------------------------------
void testParseAddOrderResponseSuccess() {
    const char* json = R"({
        "method": "add_order",
        "req_id": 42,
        "result": {
            "order_id": "OQJSXE-F5FOM-IXHVL4",
            "order_userref": 42
        },
        "success": true,
        "time_in": "2026-01-01T00:00:00.000000Z",
        "time_out": "2026-01-01T00:00:00.000100Z"
    })";

    auto result = parseKrakenAddOrderResponse(json);
    check(result.has_value(), "add_order response: recognized as an add_order message");
    check(result->userref == 42, "add_order response: userref extracted correctly");
    check(result->success, "add_order response: success flag is true");
    check(result->error.empty(), "add_order response: no error text on success");
}

void testParseAddOrderResponseFailure() {
    const char* json = R"({
        "method": "add_order",
        "req_id": 7,
        "result": {
            "order_userref": 7
        },
        "success": false,
        "error": "Insufficient funds"
    })";

    auto result = parseKrakenAddOrderResponse(json);
    check(result.has_value(), "add_order failure response: still recognized and correlatable");
    check(result->userref == 7, "add_order failure response: userref extracted even on failure");
    check(!result->success, "add_order failure response: success flag is false");
    check(result->error == "Insufficient funds", "add_order failure response: error text captured");
}

void testParseAddOrderResponseIgnoresOtherMessages() {
    const char* subscribe_ack = R"({"method":"subscribe","result":{"channel":"executions"},"success":true})";
    check(!parseKrakenAddOrderResponse(subscribe_ack),
          "add_order parser: correctly ignores a subscribe ack (different method)");

    const char* executions_msg = R"({"channel":"executions","type":"update","data":[]})";
    check(!parseKrakenAddOrderResponse(executions_msg),
          "add_order parser: correctly ignores an executions-channel message (no method field)");
}

// --- 4. executions-channel parsing -------------------------------------------
// Fixture built directly from the field names given in the review that
// prompted this integration: order_userref, exec_type, order_status,
// last_qty/cum_qty, last_price/avg_price.
void testParseExecutionsMessageFill() {
    const char* json = R"({
        "channel": "executions",
        "type": "update",
        "data": [
            {
                "order_userref": 42,
                "exec_type": "trade",
                "order_status": "filled",
                "last_qty": 0.0001,
                "cum_qty": 0.0001,
                "last_price": 77282.06,
                "avg_price": 77282.06
            }
        ]
    })";

    auto updates = parseKrakenExecutionsMessage(json);
    check(updates.size() == 1, "executions message: exactly one update parsed");
    check(updates[0].userref == 42, "executions message: userref extracted correctly");
    check(updates[0].state == OrderState::Filled, "executions message: order_status mapped to Filled");
    checkNear(updates[0].last_qty, 0.0001, 1e-9, "executions message: last_qty extracted correctly");
    checkNear(updates[0].last_price, 77282.06, 1e-2, "executions message: last_price extracted correctly");
}

void testParseExecutionsMessageMultipleUpdates() {
    // A single message can carry several order updates -- exactly the
    // same "message vs. level granularity" concern this project already
    // hit once on the market-data side (Binance/Kraken order book
    // deltas). Verifying multi-entry handling here for the same reason.
    const char* json = R"({
        "channel": "executions",
        "type": "update",
        "data": [
            {"order_userref": 1, "order_status": "filled", "last_qty": 0.001, "last_price": 100.0},
            {"order_userref": 2, "order_status": "canceled"},
            {"order_userref": 3, "order_status": "partially_filled", "last_qty": 0.0005, "last_price": 99.5}
        ]
    })";

    auto updates = parseKrakenExecutionsMessage(json);
    check(updates.size() == 3, "executions message: all three entries in one message parsed");
    check(updates[0].userref == 1 && updates[0].state == OrderState::Filled,
          "executions message: first entry (filled) correct");
    check(updates[1].userref == 2 && updates[1].state == OrderState::Canceled,
          "executions message: second entry (canceled, no qty/price fields) correct");
    check(updates[2].userref == 3 && updates[2].state == OrderState::PartiallyFilled,
          "executions message: third entry (partially_filled) correct");
}

void testParseExecutionsMessageIgnoresOtherChannels() {
    const char* book_msg = R"({"channel":"book","type":"update","data":[]})";
    auto updates = parseKrakenExecutionsMessage(book_msg);
    check(updates.empty(), "executions parser: correctly ignores a non-executions channel message");
}

// --- 5. OpenOrders / ClosedOrders reconciliation parsing ---------------------
void testOpenOrdersHasAnyOrder() {
    const char* open_json = R"({
        "error": [],
        "result": {
            "open": {
                "OQJSXE-F5FOM-IXHVL4": {"status": "open"}
            }
        }
    })";
    check(krakenOpenOrdersHasAnyOrder(open_json), "OpenOrders: detects a genuinely open order");

    const char* empty_json = R"({"error": [], "result": {"open": {}}})";
    check(!krakenOpenOrdersHasAnyOrder(empty_json),
          "OpenOrders: empty result.open correctly reports no open order");
}

void testFindClosedOrderFilled() {
    const char* closed_json = R"({
        "error": [],
        "result": {
            "closed": {
                "OQJSXE-F5FOM-IXHVL4": {
                    "status": "closed",
                    "vol_exec": "0.00010000",
                    "price": "77282.06000"
                }
            }
        }
    })";

    auto result = findKrakenClosedOrder(closed_json);
    check(result.has_value(), "ClosedOrders: order found in result.closed");
    checkNear(result->vol_exec, 0.0001, 1e-9, "ClosedOrders: vol_exec parsed correctly");
    checkNear(result->price, 77282.06, 1e-2, "ClosedOrders: price parsed correctly");
    check(result->status == "closed", "ClosedOrders: status text captured");
}

void testFindClosedOrderNumericFields() {
    // Defensive coverage for the other legal JSON shape: the WS channels
    // use numbers, and a future REST schema revision could too. The parser
    // must accept both rather than silently zeroing the fields again.
    const char* closed_json = R"({
        "error": [],
        "result": {
            "closed": {
                "OQJSXE-F5FOM-IXHVL4": {
                    "status": "closed",
                    "vol_exec": 0.0001,
                    "price": 77282.06
                }
            }
        }
    })";

    auto result = findKrakenClosedOrder(closed_json);
    check(result.has_value(), "ClosedOrders numeric fields: order found");
    checkNear(result->vol_exec, 0.0001, 1e-9,
              "ClosedOrders numeric fields: vol_exec parsed correctly");
    checkNear(result->price, 77282.06, 1e-2,
              "ClosedOrders numeric fields: price parsed correctly");
}

void testFindClosedOrderMissingNumericFields() {
    // A closed order with no fills (canceled/rejected) may omit vol_exec or
    // price entirely. Missing fields must degrade to 0.0, not throw or
    // leave uninitialized data.
    const char* closed_json = R"({
        "error": [],
        "result": {
            "closed": {
                "OQJSXE-F5FOM-IXHVL4": {
                    "status": "canceled"
                }
            }
        }
    })";

    auto result = findKrakenClosedOrder(closed_json);
    check(result.has_value(), "ClosedOrders missing fields: order still found");
    checkNear(result->vol_exec, 0.0, 1e-12,
              "ClosedOrders missing fields: vol_exec defaults to zero");
    checkNear(result->price, 0.0, 1e-12,
              "ClosedOrders missing fields: price defaults to zero");
    check(result->status == "canceled", "ClosedOrders missing fields: status captured");
}

void testFindClosedOrderNotFound() {
    const char* empty_json = R"({"error": [], "result": {"closed": {}}})";
    check(!findKrakenClosedOrder(empty_json),
          "ClosedOrders: empty result.closed correctly reports not-found");
}

// --- 6. GetWebSocketsToken parsing -------------------------------------------
void testParseWsToken() {
    const char* success_json = R"({"error": [], "result": {"token": "abc123token", "expires": 900}})";
    check(parseKrakenWsToken(success_json) == "abc123token",
          "GetWebSocketsToken: token extracted on success");

    const char* error_json = R"({"error": ["EGeneral:Invalid arguments"], "result": {}})";
    check(parseKrakenWsToken(error_json).empty(),
          "GetWebSocketsToken: empty string returned when Kraken's error array is non-empty");

    const char* missing_token_json = R"({"error": [], "result": {}})";
    check(parseKrakenWsToken(missing_token_json).empty(),
          "GetWebSocketsToken: empty string returned when token field is absent");
}

// --- 7. Balance parsing, including legacy asset code aliasing ---------------
// Kraken's Balance endpoint uses legacy asset codes (XXBT, ZUSD) rather
// than the plain BTC/USD this codebase uses elsewhere -- this aliasing
// was a real, separately-caught detail (see InventoryManager/
// AccountReconciler history), tested here at the parsing layer directly.
void testParseBalancePairLegacyAssetCodes() {
    const char* json = R"({
        "error": [],
        "result": {
            "XXBT": "0.5000000000",
            "ZUSD": "10000.0000",
            "XETH": "2.0000000000"
        }
    })";

    auto pair = parseKrakenBalancePair(json, "BTC", "USD");
    check(pair.has_value(), "balance: BTC/USD resolved via legacy XXBT/ZUSD codes");
    checkNear(pair->base_available, 0.5, 1e-9, "balance: XXBT correctly mapped to BTC base_available");
    checkNear(pair->quote_available, 10000.0, 1e-9, "balance: ZUSD correctly mapped to USD quote_available");
}

void testParseBalancePairDirectAssetCodes() {
    // Some Kraken accounts/pairs may use non-legacy codes directly (e.g.
    // "XBT" without the leading X) -- the aliasing function should accept
    // that too.
    const char* json = R"({"error": [], "result": {"XBT": "1.25", "USD": "500.00"}})";
    auto pair = parseKrakenBalancePair(json, "BTC", "USD");
    check(pair.has_value(), "balance: non-legacy XBT/USD codes also resolve");
    checkNear(pair->base_available, 1.25, 1e-9, "balance: XBT mapped correctly");
    checkNear(pair->quote_available, 500.0, 1e-9, "balance: direct USD mapped correctly");
}

void testParseBalancePairMissingAsset() {
    const char* json = R"({"error": [], "result": {"XETH": "2.0"}})";
    check(!parseKrakenBalancePair(json, "BTC", "USD"),
          "balance: nullopt returned when a requested asset is entirely absent");
}

} // namespace

int main() {
    testStatusMapping();
    testBuildAddOrderJson();
    testBuildCancelOrderJson();
    testParseAddOrderResponseSuccess();
    testParseAddOrderResponseFailure();
    testParseAddOrderResponseIgnoresOtherMessages();
    testParseExecutionsMessageFill();
    testParseExecutionsMessageMultipleUpdates();
    testParseExecutionsMessageIgnoresOtherChannels();
    testOpenOrdersHasAnyOrder();
    testFindClosedOrderFilled();
    testFindClosedOrderNumericFields();
    testFindClosedOrderMissingNumericFields();
    testFindClosedOrderNotFound();
    testParseWsToken();
    testParseBalancePairLegacyAssetCodes();
    testParseBalancePairDirectAssetCodes();
    testParseBalancePairMissingAsset();

    if (g_failures > 0) {
        std::fprintf(stderr, "\n%d test(s) FAILED\n", g_failures);
        return 1;
    }
    std::printf("\nall tests passed\n");
    return 0;
}
