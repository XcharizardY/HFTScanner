// Regression tests for BinanceOrderParsing -- specifically the bug where
// executedQty/cummulativeQuoteQty are JSON strings on the wire, but were
// being read directly as JSON numbers via simdjson's .get(double&),
// which fails silently (wrong type, no exception) rather than throwing
// or returning an error that got checked. That produced a live, real
// testnet order that genuinely filled but was reported as
// "Filled, filled_qty_delta=0, fill_price=0" -- see the fixture below
// built from the actual confirmed testnet response.
#include "BinanceOrderParsing.hpp"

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

// --- 1. mapBinanceOrderStatus, in isolation --------------------------------
void testStatusMapping() {
    check(mapBinanceOrderStatus("NEW") == OrderState::Acknowledged, "status: NEW -> Acknowledged");
    check(mapBinanceOrderStatus("PARTIALLY_FILLED") == OrderState::PartiallyFilled,
          "status: PARTIALLY_FILLED -> PartiallyFilled");
    check(mapBinanceOrderStatus("FILLED") == OrderState::Filled, "status: FILLED -> Filled");
    check(mapBinanceOrderStatus("REJECTED") == OrderState::Rejected, "status: REJECTED -> Rejected");
    check(mapBinanceOrderStatus("CANCELED") == OrderState::Canceled, "status: CANCELED -> Canceled");
    check(mapBinanceOrderStatus("EXPIRED") == OrderState::Expired, "status: EXPIRED -> Expired");
    check(mapBinanceOrderStatus("EXPIRED_IN_MATCH") == OrderState::Expired,
          "status: EXPIRED_IN_MATCH -> Expired");
    check(mapBinanceOrderStatus("SOMETHING_NEW_BINANCE_ADDS_LATER") == OrderState::Unknown,
          "status: unrecognized string -> Unknown, not a crash");
}

// --- 2. Reconciliation error classification --------------------------------
// Only Binance's documented "order does not exist" code may be treated as
// never-received. Auth failures, rate limits, and 5xx responses are
// inconclusive about whether the order is live, so they must not produce a
// synthetic Rejected event in ExecutionEngine.
void testOrderNotFoundErrorClassification() {
    check(binanceOrderDoesNotExist(-2013), "reconcile: -2013 is recognized as order-not-found");
    check(!binanceOrderDoesNotExist(-2015), "reconcile: -2015 (invalid API key) is not not-found");
    check(!binanceOrderDoesNotExist(-1003), "reconcile: -1003 (rate limit) is not not-found");
    check(!binanceOrderDoesNotExist(-1000), "reconcile: -1000 (unknown) is not not-found");
    check(!binanceOrderDoesNotExist(0), "reconcile: missing/zero code is not not-found");
}

// --- 3. The actual bug: string-typed decimal fields ------------------------
// Binance's own documented GET /api/v3/order example response (an unfilled
// NEW order): https://developers.binance.com/docs/binance-spot-api-docs
// shows executedQty/cummulativeQuoteQty as quoted strings, e.g.
// "executedQty": "0.00000000". This is the exact shape that broke silent
// .get(double&) parsing.
void testUnfilledOrderRestShape() {
    const char* json = R"({
        "symbol": "LTCBTC",
        "orderId": 1,
        "clientOrderId": "myOrder1",
        "price": "0.1",
        "origQty": "1.0",
        "executedQty": "0.00000000",
        "cummulativeQuoteQty": "0.00000000",
        "status": "NEW",
        "type": "LIMIT",
        "side": "BUY"
    })";

    BinanceOrderFill fill = parseBinanceOrderFill(json);
    check(fill.state == OrderState::Acknowledged, "unfilled REST: status NEW maps correctly");
    checkNear(fill.executed_qty, 0.0, 1e-9, "unfilled REST: executed_qty is exactly zero");
    checkNear(fill.avg_price, 0.0, 1e-9,
              "unfilled REST: avg_price is zero (not NaN) when executed_qty is zero");
}

// Reconstructed from the actual confirmed testnet run that exposed this
// bug: "BUY 0.0001 BTCUSDT" filled at fill_price=77282.06, i.e.
// cummulativeQuoteQty = 0.0001 * 77282.06 = 7.728206, formatted to 8dp
// the way Binance actually sends it. Before the fix, this fixture would
// have produced executed_qty=0.0 and avg_price=0.0 despite state==Filled
// -- exactly the silent-corruption bug this test exists to catch.
void testFilledOrderRestShape() {
    const char* json = R"({
        "symbol": "BTCUSDT",
        "orderId": 123456,
        "clientOrderId": "testnet-diag-1788293355141",
        "executedQty": "0.00010000",
        "cummulativeQuoteQty": "7.72820600",
        "status": "FILLED",
        "type": "MARKET",
        "side": "BUY"
    })";

    BinanceOrderFill fill = parseBinanceOrderFill(json);
    check(fill.state == OrderState::Filled, "filled REST: status FILLED maps correctly");
    checkNear(fill.executed_qty, 0.0001, 1e-9,
              "filled REST: executed_qty matches the real testnet fill (0.0001)");
    checkNear(fill.avg_price, 77282.06, 1e-2,
              "filled REST: avg_price is correctly derived (cummulativeQuoteQty / executedQty), "
              "matching the real testnet fill price");
}

// --- 3. The WS order.place shape: fields nested under "result" -------------
// extractBinanceOrderFillFields() (the template) is what parseMessage()
// calls directly on the already-navigated "result" value, rather than
// going through parseBinanceOrderFill()'s top-level-object convenience
// wrapper. Testing this separately is the whole point of having extracted
// a shared template: both call sites must actually run the same logic,
// not two copies that happen to look similar.
void testFilledOrderWsEnvelopeShape() {
    // Declared as std::string_view, not const char*, deliberately: passing
    // a raw const char* straight to simdjson::padded_string's constructor
    // is genuinely ambiguous (it could implicitly convert to either the
    // std::string_view or the const std::string& overload) and MSVC
    // correctly refuses to guess (C2668). string_view rules out the
    // std::string overload outright, since there's no implicit
    // string_view->string conversion -- leaving exactly one viable
    // candidate. Every other fixture in this file avoids the issue by
    // going through parseBinanceOrderFill(std::string_view) first, where
    // the conversion happens once, unambiguously, at that call boundary.
    std::string_view json = R"({
        "id": "abc-123",
        "status": 200,
        "result": {
            "symbol": "BTCUSDT",
            "orderId": 123456,
            "clientOrderId": "testnet-diag-1788293355141",
            "executedQty": "0.00010000",
            "cummulativeQuoteQty": "7.72820600",
            "status": "FILLED",
            "type": "MARKET",
            "side": "BUY"
        }
    })";

    simdjson::padded_string padded(json);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);
    auto result = doc["result"];

    BinanceOrderFill fill = extractBinanceOrderFillFields(result);
    check(fill.state == OrderState::Filled, "WS envelope: status FILLED maps correctly");
    checkNear(fill.executed_qty, 0.0001, 1e-9,
              "WS envelope: executed_qty extracted correctly from nested result");
    checkNear(fill.avg_price, 77282.06, 1e-2,
              "WS envelope: avg_price extracted correctly from nested result");
}

// --- 4. Partial fill, to exercise a non-terminal, non-zero case ------------
void testPartiallyFilledOrder() {
    const char* json = R"({
        "symbol": "BTCUSDT",
        "executedQty": "0.00005000",
        "cummulativeQuoteQty": "3.86410300",
        "status": "PARTIALLY_FILLED"
    })";

    BinanceOrderFill fill = parseBinanceOrderFill(json);
    check(fill.state == OrderState::PartiallyFilled, "partial fill: status maps correctly");
    checkNear(fill.executed_qty, 0.00005, 1e-9, "partial fill: executed_qty is the partial amount");
    checkNear(fill.avg_price, 3.864103 / 0.00005, 1e-2, "partial fill: avg_price still derives correctly");
}

} // namespace

int main() {
    testStatusMapping();
    testOrderNotFoundErrorClassification();
    testUnfilledOrderRestShape();
    testFilledOrderRestShape();
    testFilledOrderWsEnvelopeShape();
    testPartiallyFilledOrder();

    if (g_failures > 0) {
        std::fprintf(stderr, "\n%d test(s) FAILED\n", g_failures);
        return 1;
    }
    std::printf("\nall tests passed\n");
    return 0;
}
