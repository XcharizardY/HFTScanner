#include "KrakenOrderParsing.hpp"

#include <sstream>

#include "FastParse.hpp"

namespace hft {

namespace {

// Kraken's REST API serializes decimal fields (vol_exec, price, balances,
// etc.) as JSON strings, while the WS v2 channels use JSON numbers. Read
// either shape rather than silently leaving the destination at 0.0 when
// the type is not what a caller happened to expect. This is the same class
// of bug documented for Binance's executedQty/cummulativeQuoteQty: a
// type mismatch with simdjson's .get(double&) is not an exception, it just
// leaves the value untouched.
double readJsonNumber(simdjson::ondemand::value value) {
    auto type = value.type();
    if (type.error()) return 0.0;

    switch (type.value()) {
        case simdjson::ondemand::json_type::string: {
            std::string_view text;
            if (value.get_string().get(text) == simdjson::SUCCESS) return parseDouble(text);
            break;
        }
        case simdjson::ondemand::json_type::number: {
            double number = 0.0;
            if (value.get_double().get(number) == simdjson::SUCCESS) return number;
            break;
        }
        default:
            break;
    }
    return 0.0;
}

template <typename JsonValue>
double readJsonNumberField(JsonValue&& object, const char* key) {
    auto field = object[key];
    if (field.error()) return 0.0;
    return readJsonNumber(field.value());
}

} // namespace

OrderState mapKrakenExecutionStatus(std::string_view status) {
    // Kraken v2 executions-channel order_status values. Verify exact
    // strings against live docs/testnet before trusting this against a
    // funded account -- see tests/kraken_order_parsing_test.cpp for the
    // fixture-based coverage this has today, which is not a substitute
    // for that live verification (no Kraken Spot sandbox exists).
    if (status == "pending_new" || status == "new") return OrderState::Acknowledged;
    if (status == "partially_filled") return OrderState::PartiallyFilled;
    if (status == "filled") return OrderState::Filled;
    if (status == "rejected") return OrderState::Rejected;
    if (status == "canceled") return OrderState::Canceled;
    if (status == "expired") return OrderState::Expired;
    return OrderState::Unknown;
}

std::string buildKrakenAddOrderJson(uint32_t userref, const std::string& client_order_id,
                                     const std::string& symbol, OrderSide side, double quantity,
                                     const std::string& token) {
    std::ostringstream json;
    json << R"({"method":"add_order","params":{)"
         << R"("order_type":"market",)"
         << R"("side":")" << (side == OrderSide::Buy ? "buy" : "sell") << R"(",)"
         << R"("order_qty":)" << quantity << ","
         << R"("symbol":")" << symbol << R"(",)"
         << R"("order_userref":)" << userref << ","
         << R"("cl_ord_id":")" << client_order_id << R"(",)"
         << R"("token":")" << token << R"("},)"
         << R"("req_id":)" << userref << "}";
    return json.str();
}

std::string buildKrakenCancelOrderJson(uint32_t userref, const std::string& token) {
    std::ostringstream json;
    json << R"({"method":"cancel_order","params":{"order_userref":[)" << userref
         << R"(],"token":")" << token << R"("},"req_id":)" << userref << "}";
    return json.str();
}

std::optional<KrakenAddOrderResult> parseKrakenAddOrderResponse(std::string_view payload) {
    simdjson::padded_string padded(payload);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);

    std::string_view method;
    if (doc["method"].get(method) != simdjson::SUCCESS || method != "add_order") {
        return std::nullopt;
    }

    int64_t userref_raw = 0;
    if (doc["result"]["order_userref"].get(userref_raw) != simdjson::SUCCESS) {
        return std::nullopt; // can't correlate -- nothing we can do with this
    }

    KrakenAddOrderResult result;
    result.userref = static_cast<uint32_t>(userref_raw);
    doc["success"].get(result.success);

    if (!result.success) {
        std::string_view err;
        doc["error"].get(err);
        result.error = std::string(err);
    }

    return result;
}

std::vector<KrakenExecutionUpdate> parseKrakenExecutionsMessage(std::string_view payload) {
    std::vector<KrakenExecutionUpdate> updates;

    simdjson::padded_string padded(payload);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);

    std::string_view channel;
    if (doc["channel"].get(channel) != simdjson::SUCCESS || channel != "executions") {
        return updates;
    }

    for (auto entry : doc["data"]) {
        int64_t userref_raw = 0;
        if (entry["order_userref"].get(userref_raw) != simdjson::SUCCESS) continue;

        std::string_view order_status;
        entry["order_status"].get(order_status);
        OrderState state = mapKrakenExecutionStatus(order_status);
        if (state == OrderState::Unknown) continue; // e.g. a pure book-adjacent event we don't track

        KrakenExecutionUpdate update;
        update.userref = static_cast<uint32_t>(userref_raw);
        update.state = state;
        entry["last_qty"].get(update.last_qty);
        entry["last_price"].get(update.last_price);
        updates.push_back(update);
    }

    return updates;
}

bool krakenOpenOrdersHasAnyOrder(std::string_view response_body) {
    simdjson::padded_string padded(response_body);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);

    for (auto field [[maybe_unused]] : doc["result"]["open"].get_object()) {
        return true;
    }
    return false;
}

std::optional<KrakenClosedOrderResult> findKrakenClosedOrder(std::string_view response_body) {
    simdjson::padded_string padded(response_body);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);

    for (auto field : doc["result"]["closed"].get_object()) {
        auto order = field.value();
        KrakenClosedOrderResult result;
        std::string_view status;
        order["status"].get(status);
        result.status = std::string(status);
        // Kraken's REST API returns these as quoted decimal strings (e.g.
        // "0.00010000"), not JSON numbers -- readJsonNumberField handles
        // both shapes so a future schema change can't silently zero them
        // again. See the helper's comment for the live bug this fixes.
        result.vol_exec = readJsonNumberField(order, "vol_exec");
        result.price = readJsonNumberField(order, "price");
        return result;
    }
    return std::nullopt;
}

std::string parseKrakenWsToken(std::string_view response_body) {
    simdjson::padded_string padded(response_body);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);

    for (auto err [[maybe_unused]] : doc["error"]) {
        return {};
    }
    std::string_view token;
    if (doc["result"]["token"].get(token) != simdjson::SUCCESS || token.empty()) return {};
    return std::string(token);
}

std::optional<KrakenBalancePair> parseKrakenBalancePair(std::string_view response_body,
                                                         const std::string& base_asset,
                                                         const std::string& quote_asset) {
    simdjson::padded_string padded(response_body);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);

    KrakenBalancePair pair;
    bool have_base = false;
    bool have_quote = false;

    const auto is_asset = [](std::string_view venue_asset, const std::string& requested) {
        if (venue_asset == requested) return true;
        if ((requested == "BTC" || requested == "XBT") &&
            (venue_asset == "XXBT" || venue_asset == "XBT")) return true;
        if (requested == "USD" && venue_asset == "ZUSD") return true;
        return false;
    };

    for (auto field : doc["result"].get_object()) {
        std::string_view asset;
        if (field.unescaped_key().get(asset) != simdjson::SUCCESS) continue;
        std::string_view amount;
        auto value = field.value();
        if (value.get(amount) != simdjson::SUCCESS) continue;

        if (is_asset(asset, base_asset)) {
            pair.base_available = parseDouble(amount);
            have_base = true;
        } else if (is_asset(asset, quote_asset)) {
            pair.quote_available = parseDouble(amount);
            have_quote = true;
        }
    }

    if (!have_base || !have_quote) return std::nullopt;
    return pair;
}

} // namespace hft
