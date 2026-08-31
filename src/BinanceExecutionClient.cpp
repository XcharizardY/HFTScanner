#include "BinanceExecutionClient.hpp"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <random>
#include <sstream>
#include <utility>

#include "Signing.hpp"
#include "FastParse.hpp"

namespace hft {

namespace {

std::string generateRequestId() {
    // Not a real UUID generator -- just needs to be unique enough within
    // one connection's lifetime to correlate requests and responses.
    static std::mt19937_64 rng{std::random_device{}()};
    static std::atomic<uint64_t> counter{0};
    std::ostringstream oss;
    oss << std::hex << rng() << "-" << counter.fetch_add(1, std::memory_order_relaxed);
    return oss.str();
}

OrderState mapBinanceStatus(std::string_view status) {
    if (status == "NEW") return OrderState::Acknowledged;
    if (status == "PARTIALLY_FILLED") return OrderState::PartiallyFilled;
    if (status == "FILLED") return OrderState::Filled;
    if (status == "REJECTED") return OrderState::Rejected;
    if (status == "CANCELED") return OrderState::Canceled;
    if (status == "EXPIRED" || status == "EXPIRED_IN_MATCH") return OrderState::Expired;
    return OrderState::Unknown;
}

} // namespace

BinanceExecutionClient::BinanceExecutionClient(std::string api_key, std::string api_secret,
                                                 moodycamel::ConcurrentQueue<OrderEvent>& out_queue,
                                                 bool use_testnet)
    : api_key_(std::move(api_key)),
      api_secret_(std::move(api_secret)),
      out_queue_(out_queue),
      use_testnet_(use_testnet) {
    if (use_testnet_) {
        spdlog::warn("[binance-exec] using TESTNET "
                     "(ws-api.testnet.binance.vision / testnet.binance.vision) -- "
                     "orders placed here use Binance's virtual testnet funds, not real capital");
    }
}

void BinanceExecutionClient::pushEvent(OrderEvent ev) { out_queue_.enqueue(std::move(ev)); }

void BinanceExecutionClient::run() {
    doConnect();
    ioc_.run();
}

void BinanceExecutionClient::stop() {
    stopping_ = true;
    ioc_.stop();
}

void BinanceExecutionClient::doConnect() {
    try {
        const std::string host = use_testnet_ ? "ws-api.testnet.binance.vision" : "ws-api.binance.com";
        auto const results = resolver_.resolve(host, "443");
        beast::get_lowest_layer(ws_).connect(results);
        beast::get_lowest_layer(ws_).socket().set_option(tcp::no_delay(true));

        if (!SSL_set_tlsext_host_name(ws_.next_layer().native_handle(), host.c_str())) {
            spdlog::error("[binance-exec] SNI setup failed");
            scheduleReconnect();
            return;
        }

        ws_.next_layer().handshake(ssl::stream_base::client);
        ws_.set_option(websocket::stream_base::decorator([](websocket::request_type& req) {
            req.set(beast::http::field::user_agent, "hft-scanner-exec/0.1");
        }));
        ws_.handshake(host, "/ws-api/v3");

        connected_ = true;
        spdlog::info("[binance-exec] connected{}", use_testnet_ ? " (testnet)" : "");
        backoff_.reset();
        doRead();
    } catch (const std::exception& e) {
        spdlog::error("[binance-exec] connect failed: {}", e.what());
        scheduleReconnect();
    }
}

void BinanceExecutionClient::doRead() {
    ws_.async_read(buffer_, [this](beast::error_code ec, std::size_t) {
        if (ec) {
            connected_ = false;
            if (!stopping_) {
                spdlog::warn("[binance-exec] read error: {} -- reconnecting", ec.message());
                scheduleReconnect();
            }
            return;
        }

        auto data = beast::buffers_to_string(buffer_.data());
        buffer_.consume(buffer_.size());

        try {
            parseMessage(data);
        } catch (const std::exception& e) {
            spdlog::warn("[binance-exec] failed to parse message: {}", e.what());
        }

        doRead();
    });
}

void BinanceExecutionClient::scheduleReconnect() {
    if (stopping_) return;
    auto delay = backoff_.next();
    spdlog::info("[binance-exec] reconnecting in {}ms", delay.count());
    auto timer = std::make_shared<net::steady_timer>(ioc_, delay);
    timer->async_wait([this, timer](beast::error_code) {
        if (stopping_) return;
        doConnect();
    });
}

bool BinanceExecutionClient::placeMarketOrder(const std::string& client_order_id,
                                               const std::string& symbol, OrderSide side,
                                               double quantity) {
    if (!connected_) {
        spdlog::error("[binance-exec] placeMarketOrder({}) called while not connected",
                      client_order_id);
        return false;
    }

    uint64_t timestamp_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());

    // Params sorted alphabetically by key -- required for the signature
    // payload per Binance's documented HMAC scheme.
    std::map<std::string, std::string> params;
    params["apiKey"] = api_key_;
    params["newClientOrderId"] = client_order_id;
    params["newOrderRespType"] = "FULL"; // synchronous fill info, see header comment
    params["quantity"] = std::to_string(quantity);
    params["side"] = (side == OrderSide::Buy) ? "BUY" : "SELL";
    params["symbol"] = symbol;
    params["timestamp"] = std::to_string(timestamp_ms);
    params["type"] = "MARKET";

    std::ostringstream payload;
    bool first = true;
    for (const auto& [k, v] : params) {
        if (!first) payload << '&';
        payload << k << '=' << v;
        first = false;
    }
    std::string signature = crypto::hmacSha256Hex(api_secret_, payload.str());

    std::string request_id = generateRequestId();
    {
        std::lock_guard lock(request_map_mutex_);
        request_id_to_client_order_id_[request_id] = client_order_id;
    }

    std::ostringstream json;
    json << R"({"id":")" << request_id << R"(","method":"order.place","params":{)"
         << R"("apiKey":")" << api_key_ << R"(",)"
         << R"("newClientOrderId":")" << client_order_id << R"(",)"
         << R"("newOrderRespType":"FULL",)"
         << R"("quantity":)" << quantity << ","
         << R"("side":")" << params["side"] << R"(",)"
         << R"("symbol":")" << symbol << R"(",)"
         << R"("timestamp":)" << timestamp_ms << ","
         << R"("type":"MARKET",)"
         << R"("signature":")" << signature << R"("})"
         << "}";

    try {
        ws_.write(net::buffer(json.str()));
        return true;
    } catch (const std::exception& e) {
        spdlog::error("[binance-exec] failed to send order.place for {}: {}", client_order_id,
                      e.what());
        return false;
    }
}

void BinanceExecutionClient::queryOrderStatusAsync(const std::string& client_order_id,
                                                     const std::string& symbol) {
    std::thread([this, client_order_id, symbol] {
        try {
            namespace http = beast::http;
            net::io_context rest_ioc;
            ssl::context ctx(ssl::context::tlsv12_client);
            tcp::resolver resolver(rest_ioc);
            beast::ssl_stream<beast::tcp_stream> stream(rest_ioc, ctx);

            const std::string rest_host = use_testnet_ ? "testnet.binance.vision" : "api.binance.com";
            if (!SSL_set_tlsext_host_name(stream.native_handle(), rest_host.c_str())) {
                spdlog::error("[binance-exec] reconciliation: SNI setup failed for {}",
                              client_order_id);
                return;
            }

            auto const results = resolver.resolve(rest_host, "443");
            beast::get_lowest_layer(stream).connect(results);
            stream.handshake(ssl::stream_base::client);

            uint64_t timestamp_ms = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());

            // Same alphabetical-sort-then-HMAC scheme as placeMarketOrder --
            // GET /api/v3/order is a standard signed Binance REST endpoint,
            // documented as sharing the WS API's query/fill shape.
            std::map<std::string, std::string> params;
            params["apiKey"] = api_key_;
            params["origClientOrderId"] = client_order_id;
            params["symbol"] = symbol;
            params["timestamp"] = std::to_string(timestamp_ms);

            std::ostringstream payload;
            bool first = true;
            for (const auto& [k, v] : params) {
                if (!first) payload << '&';
                payload << k << '=' << v;
                first = false;
            }
            std::string signature = crypto::hmacSha256Hex(api_secret_, payload.str());

            std::string target = "/api/v3/order?" + payload.str() + "&signature=" + signature;
            http::request<http::string_body> req{http::verb::get, target, 11};
            req.set(http::field::host, rest_host);
            req.set(http::field::user_agent, "hft-scanner-exec/0.1");
            http::write(stream, req);

            beast::flat_buffer buf;
            http::response<http::string_body> res;
            http::read(stream, buf, res);

            beast::error_code ec;
            stream.shutdown(ec);

            simdjson::padded_string padded(res.body());
            simdjson::ondemand::parser parser;
            simdjson::ondemand::document doc = parser.iterate(padded);

            if (res.result() != http::status::ok) {
                // Binance's error shape: {"code":-2013,"msg":"Order does not exist."}
                // -2013 specifically means Binance never recorded this order --
                // safe to treat as never-happened, same as Kraken's
                // not-found-in-either-Open/ClosedOrders case.
                int64_t code = 0;
                doc["code"].get(code);
                std::string_view msg;
                doc["msg"].get(msg);
                spdlog::warn("[binance-exec] reconciliation: {} query failed code={} msg={} -- "
                             "treating as never received",
                             client_order_id, code, std::string(msg));
                pushEvent(OrderEvent{client_order_id, ExchangeId::Binance, OrderState::Rejected, 0,
                                      0, "reconciled: " + std::string(msg)});
                return;
            }

            std::string_view status_str;
            doc["status"].get(status_str);
            OrderState state = mapBinanceStatus(status_str);

            double executed_qty = 0.0;
            doc["executedQty"].get(executed_qty);
            double cumm_quote = 0.0;
            doc["cummulativeQuoteQty"].get(cumm_quote);
            double avg_price = (executed_qty > 0.0) ? cumm_quote / executed_qty : 0.0;

            spdlog::warn("[binance-exec] reconciliation: {} resolved to {} (executedQty={}) -- "
                         "ack/fill was likely dropped, not the order",
                         client_order_id, hft::toString(state), executed_qty);
            pushEvent(OrderEvent{client_order_id, ExchangeId::Binance, state, executed_qty,
                                  avg_price, ""});
        } catch (const std::exception& e) {
            spdlog::error("[binance-exec] reconciliation query for {} threw: {} -- inconclusive, "
                         "ExecutionEngine's secondary timeout will escalate",
                         client_order_id, e.what());
        }
    }).detach();
}

void BinanceExecutionClient::queryBalancesAsync(const std::string& base_asset,
                                                 const std::string& quote_asset,
                                                 BalanceCallback callback) {
    std::thread([this, base_asset, quote_asset, callback = std::move(callback)] {
        const auto fail = [&callback] { callback(std::nullopt); };
        try {
            namespace http = beast::http;
            net::io_context rest_ioc;
            ssl::context ctx(ssl::context::tlsv12_client);
            tcp::resolver resolver(rest_ioc);
            beast::ssl_stream<beast::tcp_stream> stream(rest_ioc, ctx);
            const std::string rest_host = use_testnet_ ? "testnet.binance.vision" : "api.binance.com";
            if (!SSL_set_tlsext_host_name(stream.native_handle(), rest_host.c_str())) {
                fail();
                return;
            }
            const auto results = resolver.resolve(rest_host, "443");
            beast::get_lowest_layer(stream).connect(results);
            stream.handshake(ssl::stream_base::client);

            const uint64_t timestamp_ms = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count());
            const std::string payload = "timestamp=" + std::to_string(timestamp_ms);
            const std::string signature = crypto::hmacSha256Hex(api_secret_, payload);
            http::request<http::string_body> req{
                http::verb::get, "/api/v3/account?" + payload + "&signature=" + signature, 11};
            req.set(http::field::host, rest_host);
            req.set("X-MBX-APIKEY", api_key_);
            http::write(stream, req);
            beast::flat_buffer buffer;
            http::response<http::string_body> res;
            http::read(stream, buffer, res);
            beast::error_code ec;
            stream.shutdown(ec);
            if (res.result() != http::status::ok) {
                spdlog::error("[inventory] Binance account returned HTTP {}", res.result_int());
                fail();
                return;
            }

            simdjson::padded_string padded(res.body());
            simdjson::ondemand::parser parser;
            simdjson::ondemand::document doc = parser.iterate(padded);
            VenueBalance balance;
            bool have_base = false;
            bool have_quote = false;
            for (auto entry : doc["balances"]) {
                std::string_view asset;
                if (entry["asset"].get(asset) != simdjson::SUCCESS) continue;
                std::string_view free_amount;
                entry["free"].get(free_amount);
                // Use Binance's free amount, not free+locked: funds reserved
                // by another order cannot safely fund a new arbitrage leg.
                const double available = parseDouble(free_amount);
                if (asset == base_asset) {
                    balance.base_available = available;
                    have_base = true;
                } else if (asset == quote_asset) {
                    balance.quote_available = available;
                    have_quote = true;
                }
            }
            if (!have_base || !have_quote) {
                spdlog::error("[inventory] Binance account did not include {} / {}", base_asset,
                              quote_asset);
                fail();
                return;
            }
            balance.observed_at = std::chrono::steady_clock::now();
            callback(balance);
        } catch (const std::exception& e) {
            spdlog::error("[inventory] Binance account reconciliation threw: {}", e.what());
            fail();
        }
    }).detach();
}

void BinanceExecutionClient::parseMessage(std::string_view payload) {
    simdjson::padded_string padded(payload);
    simdjson::ondemand::document doc = json_parser_.iterate(padded);

    std::string_view request_id;
    if (doc["id"].get(request_id) != simdjson::SUCCESS) return; // not a response we care about

    std::string client_order_id;
    {
        std::lock_guard lock(request_map_mutex_);
        auto it = request_id_to_client_order_id_.find(std::string(request_id));
        if (it != request_id_to_client_order_id_.end()) {
            client_order_id = it->second;
            request_id_to_client_order_id_.erase(it);
        }
    }

    int64_t status_code = 0;
    if (doc["status"].get(status_code) == simdjson::SUCCESS && status_code != 200) {
        std::string_view msg;
        doc["error"]["msg"].get(msg);
        spdlog::error("[binance-exec] order.place error for {}: {} ({})", client_order_id,
                      std::string(msg), status_code);
        if (!client_order_id.empty()) {
            pushEvent(OrderEvent{client_order_id, ExchangeId::Binance, OrderState::Rejected, 0, 0,
                                  std::string(msg)});
        }
        return;
    }

    // Re-parse the document's "result" object -- simdjson's on-demand API
    // is forward-only, so once we've read doc["status"] above we can't
    // also read doc["result"] from the *same* document iteration; a
    // second iterate() over the same buffer is the simplest fix here
    // (this is a low-frequency path -- order acks, not market data -- so
    // the extra parse pass is not a hot-path concern).
    simdjson::ondemand::parser second_parser;
    simdjson::ondemand::document doc2 = second_parser.iterate(padded);
    auto result = doc2["result"];

    std::string_view coid;
    if (result["clientOrderId"].get(coid) == simdjson::SUCCESS) {
        client_order_id = std::string(coid);
    }
    if (client_order_id.empty()) return;

    std::string_view status_str;
    result["status"].get(status_str);
    OrderState state = mapBinanceStatus(status_str);

    double executed_qty = 0.0;
    result["executedQty"].get(executed_qty);
    double cumm_quote = 0.0;
    result["cummulativeQuoteQty"].get(cumm_quote);
    double avg_price = (executed_qty > 0.0) ? cumm_quote / executed_qty : 0.0;

    pushEvent(OrderEvent{client_order_id, ExchangeId::Binance, state, executed_qty, avg_price, ""});
}

} // namespace hft
