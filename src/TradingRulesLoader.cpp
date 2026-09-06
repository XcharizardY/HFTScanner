#include "TradingRulesLoader.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <spdlog/spdlog.h>
#include <simdjson.h>

#include <algorithm>
#include <string>

#include "FastParse.hpp"

namespace hft {

namespace {
namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = net::ip::tcp;

std::optional<std::string> getPublicJson(const char* host, const std::string& target) {
    try {
        net::io_context ioc;
        ssl::context ctx(ssl::context::tlsv12_client);
        tcp::resolver resolver(ioc);
        beast::ssl_stream<beast::tcp_stream> stream(ioc, ctx);

        if (!SSL_set_tlsext_host_name(stream.native_handle(), host)) return std::nullopt;

        const auto results = resolver.resolve(host, "443");
        beast::get_lowest_layer(stream).connect(results);
        stream.handshake(ssl::stream_base::client);

        http::request<http::string_body> req{http::verb::get, target, 11};
        req.set(http::field::host, host);
        req.set(http::field::user_agent, "hft-scanner/0.2");

        http::write(stream, req);

        beast::flat_buffer buffer;
        http::response<http::string_body> response;
        http::read(stream, buffer, response);

        beast::error_code ec;
        stream.shutdown(ec);

        if (response.result() != http::status::ok) {
            spdlog::error("[rules] {}{} returned HTTP {}", host, target, response.result_int());
            return std::nullopt;
        }

        return response.body();
    } catch (const std::exception& e) {
        spdlog::error("[rules] {}{} failed: {}", host, target, e.what());
        return std::nullopt;
    }
}
} // namespace

std::optional<TradingRules> fetchBinanceTradingRules(std::string_view symbol) {
    auto body = getPublicJson("api.binance.com", "/api/v3/exchangeInfo?symbol=" +
                              std::string(symbol));
    if (!body) return std::nullopt;

    try {
        simdjson::padded_string padded(*body);
        simdjson::ondemand::parser parser;
        simdjson::ondemand::document doc = parser.iterate(padded);

        TradingRules rules;
        // LOT_SIZE governs orders generally; MARKET_LOT_SIZE, when Binance
        // includes it, specifically governs MARKET orders (all this system
        // ever places) and can be stricter. Track both, then take the
        // stricter (larger) step/minQty of the two -- satisfying the
        // stricter constraint guarantees satisfying the looser one too, so
        // this is safe regardless of exactly how Binance prioritizes the
        // two internally.
        double lot_step = 0.0, lot_min_qty = 0.0;
        double market_lot_step = 0.0, market_lot_min_qty = 0.0;

        for (auto entry : doc["symbols"]) {
            for (auto filter : entry["filters"]) {
                std::string_view type;
                if (filter["filterType"].get(type) != simdjson::SUCCESS) continue;

                std::string_view value;
                if (type == "PRICE_FILTER" && filter["tickSize"].get(value) == simdjson::SUCCESS) {
                    rules.price_tick = parseDouble(value);
                } else if (type == "LOT_SIZE") {
                    if (filter["minQty"].get(value) == simdjson::SUCCESS) {
                        lot_min_qty = parseDouble(value);
                    }
                    // simdjson's ondemand cursor is forward-only; Binance
                    // emits minQty before stepSize in LOT_SIZE filters.
                    if (filter["stepSize"].get(value) == simdjson::SUCCESS) {
                        lot_step = parseDouble(value);
                    }
                } else if (type == "MARKET_LOT_SIZE") {
                    if (filter["minQty"].get(value) == simdjson::SUCCESS) {
                        market_lot_min_qty = parseDouble(value);
                    }
                    if (filter["stepSize"].get(value) == simdjson::SUCCESS) {
                        market_lot_step = parseDouble(value);
                    }
                } else if (type == "MIN_NOTIONAL" || type == "NOTIONAL") {
                    if (filter["minNotional"].get(value) == simdjson::SUCCESS) {
                        rules.min_notional = parseDouble(value);
                    }
                }
            }
            break;
        }

        rules.quantity_step = std::max(lot_step, market_lot_step);
        rules.min_quantity = std::max(lot_min_qty, market_lot_min_qty);

        if (!rules.isConfigured()) return std::nullopt;

        spdlog::info("[rules] Binance {} tick={} step={} (lot={} market_lot={}) min_qty={} "
                     "min_notional={}", symbol, rules.price_tick, rules.quantity_step, lot_step,
                     market_lot_step, rules.min_quantity, rules.min_notional);

        return rules;
    } catch (const std::exception& e) {
        spdlog::error("[rules] Binance {} parse failed: {}", symbol, e.what());
        return std::nullopt;
    }
}

std::optional<TradingRules> fetchKrakenTradingRules(std::string_view pair) {
    auto body = getPublicJson("api.kraken.com", "/0/public/AssetPairs?pair=" + std::string(pair));
    if (!body) return std::nullopt;

    try {
        simdjson::padded_string padded(*body);
        simdjson::ondemand::parser parser;
        simdjson::ondemand::document doc = parser.iterate(padded);

        TradingRules rules;
        for (auto field : doc["result"].get_object()) {
            auto info = field.value();
            int64_t pair_decimals = 0;
            int64_t lot_decimals = 0;
            std::string_view ordermin;

            info["pair_decimals"].get(pair_decimals);
            info["lot_decimals"].get(lot_decimals);
            info["ordermin"].get(ordermin);

            if (pair_decimals < 0 || lot_decimals < 0 || pair_decimals > 18 || lot_decimals > 18) {
                return std::nullopt;
            }

            double price_tick = 1.0;
            double quantity_step = 1.0;
            for (int64_t i = 0; i < pair_decimals; ++i) price_tick *= 0.1;
            for (int64_t i = 0; i < lot_decimals; ++i) quantity_step *= 0.1;

            rules = TradingRules{price_tick, quantity_step, parseDouble(ordermin), 0.0};
            rules.price_decimals = static_cast<int>(pair_decimals);
            rules.qty_decimals = static_cast<int>(lot_decimals);
            break;
        }

        if (!rules.isConfigured()) return std::nullopt;

        spdlog::info("[rules] Kraken {} tick={} step={} min_qty={} price_decimals={} "
                     "qty_decimals={}", pair, rules.price_tick, rules.quantity_step,
                     rules.min_quantity, rules.price_decimals, rules.qty_decimals);

        return rules;
    } catch (const std::exception& e) {
        spdlog::error("[rules] Kraken {} parse failed: {}", pair, e.what());
        return std::nullopt;
    }
}

} // namespace hft