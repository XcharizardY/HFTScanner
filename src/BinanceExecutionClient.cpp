#include "BinanceExecutionClient.hpp"

#include <boost/asio/dispatch.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <iomanip>
#include <map>
#include <memory>
#include <random>
#include <sstream>
#include <utility>

#include "Signing.hpp"
#include "FastParse.hpp"
#include "BinanceOrderParsing.hpp"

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

bool BinanceExecutionClient::writeOnIoThread(std::string payload) {
    if (stopping_.load(std::memory_order_relaxed) ||
        !connected_.load(std::memory_order_relaxed) || ioc_.stopped()) {
        return false;
    }

    auto promise = std::make_shared<std::promise<bool>>();
    auto future = promise->get_future();
    auto cancelled = std::make_shared<std::atomic<bool>>(false);

    // Every ws_ access -- the read loop, this write, and doConnect()'s
    // ws_.reset()/emplace() on reconnect -- must happen on ioc_'s single
    // thread. Calling ws_->write() directly from the strategy thread raced
    // with reconnects replacing ws_ and violated Beast's single-threaded
    // stream access rule.
    net::dispatch(ioc_, [this, payload = std::move(payload), promise, cancelled] {
        bool ok = false;
        if (!cancelled->load(std::memory_order_relaxed) &&
            connected_.load(std::memory_order_relaxed) && ws_) {
            try {
                ws_->write(net::buffer(payload));
                ok = true;
            } catch (const std::exception& e) {
                spdlog::error("[binance-exec] WebSocket write failed: {}", e.what());
            }
        }
        try {
            promise->set_value(ok);
        } catch (const std::future_error&) {
            // Caller gave up waiting; nothing to deliver.
        }
    });

    // The I/O thread only runs non-blocking handlers, so this normally
    // completes in microseconds. Bound the wait so a stopped/stalled
    // io_context cannot hang the strategy thread forever.
    if (future.wait_for(std::chrono::seconds(2)) != std::future_status::ready) {
        cancelled->store(true, std::memory_order_relaxed);
        spdlog::error("[binance-exec] timed out waiting for I/O thread to send request");
        return false;
    }
    return future.get();
}

void BinanceExecutionClient::run() {
    doConnect();
    ioc_.run();
}

void BinanceExecutionClient::stop() {
    stopping_.store(true, std::memory_order_relaxed);
    ioc_.stop();
    background_tasks_.shutdown();
}

void BinanceExecutionClient::doConnect() {
    try {
        // Rebuild the transport for every attempt; see ExchangeClient's
        // equivalent comment. Reusing a websocket/SSL stream after a read
        // error cannot work.
        buffer_.consume(buffer_.size());
        ws_.reset();
        ws_.emplace(ioc_, ssl_ctx_);

        const std::string host = use_testnet_ ? "ws-api.testnet.binance.vision" : "ws-api.binance.com";
        auto const results = resolver_.resolve(host, "443");
        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        beast::get_lowest_layer(*ws_).connect(results);
        beast::get_lowest_layer(*ws_).socket().set_option(tcp::no_delay(true));

        if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), host.c_str())) {
            spdlog::error("[binance-exec] SNI setup failed");
            scheduleReconnect();
            return;
        }

        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        ws_->next_layer().handshake(ssl::stream_base::client);
        ws_->set_option(websocket::stream_base::decorator([](websocket::request_type& req) {
            req.set(beast::http::field::user_agent, "hft-scanner-exec/0.1");
        }));
        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        ws_->handshake(host, "/ws-api/v3");

        connected_.store(true, std::memory_order_relaxed);
        spdlog::info("[binance-exec] connected{}", use_testnet_ ? " (testnet)" : "");
        backoff_.reset();
        // Clear the handshake deadline before the long-lived read loop.
        beast::get_lowest_layer(*ws_).expires_never();
        doRead();
    } catch (const std::exception& e) {
        spdlog::error("[binance-exec] connect failed: {}", e.what());
        scheduleReconnect();
    }
}

void BinanceExecutionClient::doRead() {
    ws_->async_read(buffer_, [this](beast::error_code ec, std::size_t) {
        if (ec) {
            connected_.store(false, std::memory_order_relaxed);
            if (!stopping_.load(std::memory_order_relaxed)) {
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
    if (stopping_.load(std::memory_order_relaxed)) return;
    auto delay = backoff_.next();
    spdlog::info("[binance-exec] reconnecting in {}ms", delay.count());
    auto timer = std::make_shared<net::steady_timer>(ioc_, delay);
    timer->async_wait([this, timer](beast::error_code) {
        if (stopping_.load(std::memory_order_relaxed)) return;
        doConnect();
    });
}

bool BinanceExecutionClient::placeMarketOrder(const std::string& client_order_id,
                                               const std::string& symbol, OrderSide side,
                                               double quantity) {
    if (!connected_.load(std::memory_order_relaxed)) {
        spdlog::error("[binance-exec] placeMarketOrder({}) called while not connected",
                      client_order_id);
        return false;
    }

    uint64_t timestamp_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());

    // Binance's quantity regex rejects scientific notation, which is what
    // operator<< on a raw double defaults to for small magnitudes (e.g.
    // 0.00001 -> "1e-05"). Format once, here, to a fixed-notation string
    // and use THIS SAME STRING for both the signature payload below and
    // the JSON body -- using two different representations (as a prior
    // version of this function did: std::to_string() for the signature,
    // raw stream insertion for the JSON) doesn't just risk the regex
    // rejection, it risks the signature being computed over a different
    // string than what's actually sent, which Binance would reject as an
    // invalid signature regardless of the quantity's formatting.
    std::ostringstream qty_ss;
    qty_ss << std::fixed << std::setprecision(8) << quantity;
    std::string qty_str = qty_ss.str();
    qty_str.erase(qty_str.find_last_not_of('0') + 1, std::string::npos);
    if (!qty_str.empty() && qty_str.back() == '.') qty_str.pop_back();

    // Params sorted alphabetically by key -- required for the signature
    // payload per Binance's documented HMAC scheme.
    std::map<std::string, std::string> params;
    params["apiKey"] = api_key_;
    params["newClientOrderId"] = client_order_id;
    params["newOrderRespType"] = "FULL"; // synchronous fill info, see header comment
    params["quantity"] = qty_str;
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
         << R"("quantity":")" << qty_str << R"(",)"
         << R"("side":")" << params["side"] << R"(",)"
         << R"("symbol":")" << symbol << R"(",)"
         << R"("timestamp":)" << timestamp_ms << ","
         << R"("type":"MARKET",)"
         << R"("signature":")" << signature << R"("})"
         << "}";

    if (writeOnIoThread(json.str())) return true;

    // The request never went out; drop its correlation entry so the map
    // doesn't accumulate stale entries for failed dispatches.
    {
        std::lock_guard lock(request_map_mutex_);
        request_id_to_client_order_id_.erase(request_id);
    }
    spdlog::error("[binance-exec] failed to send order.place for {}", client_order_id);
    return false;
}

void BinanceExecutionClient::queryOrderStatusAsync(const std::string& client_order_id,
                                                     const std::string& symbol) {
    background_tasks_.run([this, client_order_id, symbol] {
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
            // Bound every blocking phase: stop() waits for this task.
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
            beast::get_lowest_layer(stream).connect(results);
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
            stream.handshake(ssl::stream_base::client);

            uint64_t timestamp_ms = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());

            // GET /api/v3/order is a signed REST endpoint. Unlike the
            // WebSocket API, REST receives the API key in X-MBX-APIKEY, not
            // as a query parameter (and therefore not in the HMAC payload).
            std::map<std::string, std::string> params;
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
            req.set("X-MBX-APIKEY", api_key_);
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
            http::write(stream, req);

            beast::flat_buffer buf;
            http::response<http::string_body> res;
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
            http::read(stream, buf, res);

            beast::error_code ec;
            stream.shutdown(ec);

            simdjson::padded_string padded(res.body());
            simdjson::ondemand::parser parser;
            simdjson::ondemand::document doc = parser.iterate(padded);

            if (res.result() != http::status::ok) {
                // Binance's error shape: {"code":-2013,"msg":"Order does not exist."}
                // Only -2013 means Binance never recorded this order -- safe
                // to treat as never-happened, same as Kraken's
                // not-found-in-either-Open/ClosedOrders case. Any other
                // non-200 (bad signature, rate limit, 5xx) says nothing
                // about whether the order is live; pushing Rejected there
                // would make ExecutionEngine believe a possibly-live leg
                // was never sent. Leave those inconclusive so the
                // secondary timeout escalates instead.
                int64_t code = 0;
                std::string_view msg;
                doc["code"].get(code);
                doc["msg"].get(msg);
                if (binanceOrderDoesNotExist(code)) {
                    spdlog::warn("[binance-exec] reconciliation: {} query failed code={} msg={} -- "
                                 "treating as never received",
                                 client_order_id, code, std::string(msg));
                    pushEvent(OrderEvent{client_order_id, ExchangeId::Binance,
                                          OrderState::Rejected, 0, 0,
                                          "reconciled: " + std::string(msg)});
                } else {
                    spdlog::warn("[binance-exec] reconciliation: {} query failed code={} msg={} -- "
                                 "inconclusive, leaving it to the secondary timeout",
                                 client_order_id, code, std::string(msg));
                }
                return;
            }

            // Binance returns decimal response fields (executedQty,
            // cummulativeQuoteQty) as JSON STRINGS, not numbers -- see
            // BinanceOrderParsing.hpp for the full explanation and the
            // live bug this used to cause. Delegates to the same shared
            // extraction logic parseMessage() uses below, so this can
            // never drift out of sync with that path again. Deliberately
            // the ONLY place this reads "status" off `doc` -- reading it
            // twice (once here, once inside the shared helper) would risk
            // relying on simdjson's on-demand parser supporting a second
            // read of an already-consumed field, which isn't worth betting
            // on when just not doing that is free.
            auto fill = extractBinanceOrderFillFields(doc);

            spdlog::warn("[binance-exec] reconciliation: {} resolved to {} (executedQty={}) -- "
                         "ack/fill was likely dropped, not the order",
                         client_order_id, hft::toString(fill.state), fill.executed_qty);
            pushEvent(OrderEvent{client_order_id, ExchangeId::Binance, fill.state,
                                  fill.executed_qty, fill.avg_price, ""});
        } catch (const std::exception& e) {
            spdlog::error("[binance-exec] reconciliation query for {} threw: {} -- inconclusive, "
                         "ExecutionEngine's secondary timeout will escalate",
                         client_order_id, e.what());
        }
    });
}

void BinanceExecutionClient::queryBalancesAsync(const std::string& base_asset,
                                                 const std::string& quote_asset,
                                                 BalanceCallback callback) {
    // Copy rather than move the callback: if the client is already shutting
    // down, run() refuses the task and the caller still needs its failure
    // notification instead of silently hanging.
    const bool started = background_tasks_.run([this, base_asset, quote_asset, callback] {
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
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
            beast::get_lowest_layer(stream).connect(results);
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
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
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
            http::write(stream, req);
            beast::flat_buffer buffer;
            http::response<http::string_body> res;
            beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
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
    });
    if (!started) {
        callback(std::nullopt);
    }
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

    // Same JSON-string-not-number issue noted in BinanceOrderParsing.hpp.
    // This is the path that actually produced the "Filled,
    // filled_qty_delta=0, fill_price=0" symptom seen in testnet:
    // order.place's own response goes through here, not through
    // queryOrderStatusAsync() (that's only the stuck-leg reconciliation
    // fallback). Shares the same extraction logic as that path now, via
    // extractBinanceOrderFillFields(), so the two can't silently diverge
    // again the way they did before this bug was found. Deliberately the
    // ONLY place this reads "status" off `result` -- see the analogous
    // comment in queryOrderStatusAsync() for why not reading it twice
    // matters here.
    auto fill = extractBinanceOrderFillFields(result);

    pushEvent(OrderEvent{client_order_id, ExchangeId::Binance, fill.state, fill.executed_qty,
                          fill.avg_price, ""});
}

} // namespace hft
