#include "KrakenExecutionClient.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/post.hpp>
#include <boost/beast/http.hpp>
#include <spdlog/spdlog.h>

#include <chrono>
#include <future>
#include <memory>
#include <sstream>
#include <thread>
#include <utility>

#include "Signing.hpp"
#include "FastParse.hpp"
#include "KrakenOrderParsing.hpp"

namespace hft {

KrakenExecutionClient::KrakenExecutionClient(std::string api_key, std::string api_secret,
                                              moodycamel::ConcurrentQueue<OrderEvent>& out_queue)
    : api_key_(std::move(api_key)), api_secret_(std::move(api_secret)), out_queue_(out_queue) {}

void KrakenExecutionClient::pushEvent(OrderEvent ev) { out_queue_.enqueue(std::move(ev)); }

bool KrakenExecutionClient::writeOnIoThread(std::string payload) {
    if (stopping_.load(std::memory_order_relaxed) ||
        !connected_.load(std::memory_order_relaxed) || ioc_.stopped()) {
        return false;
    }

    auto promise = std::make_shared<std::promise<bool>>();
    auto future = promise->get_future();
    auto cancelled = std::make_shared<std::atomic<bool>>(false);

    // Every ws_ access -- the read loop, this write, and doConnect()'s
    // ws_.reset()/emplace() on reconnect -- must happen on ioc_'s single
    // thread. placeMarketOrder() is called from the strategy thread; writing
    // ws_ directly from there raced with reconnects replacing ws_ and with
    // other writes.
    net::dispatch(ioc_, [this, payload = std::move(payload), promise, cancelled] {
        bool ok = false;
        if (!cancelled->load(std::memory_order_relaxed) &&
            connected_.load(std::memory_order_relaxed) && ws_) {
            try {
                ws_->write(net::buffer(payload));
                ok = true;
            } catch (const std::exception& e) {
                spdlog::error("[kraken-exec] WebSocket write failed: {}", e.what());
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
        spdlog::error("[kraken-exec] timed out waiting for I/O thread to send request");
        return false;
    }
    return future.get();
}

uint32_t KrakenExecutionClient::allocateUserref(const std::string& client_order_id) {
    uint32_t userref = next_userref_.fetch_add(1, std::memory_order_relaxed);
    std::lock_guard lock(userref_map_mutex_);
    client_id_to_userref_[client_order_id] = userref;
    userref_to_client_id_[userref] = client_order_id;
    return userref;
}

std::string KrakenExecutionClient::clientOrderIdForUserref(uint32_t userref) {
    std::lock_guard lock(userref_map_mutex_);
    auto it = userref_to_client_id_.find(userref);
    return it != userref_to_client_id_.end() ? it->second : std::string();
}

void KrakenExecutionClient::run() {
    fetchTokenAndConnect();
    ioc_.run();
}

void KrakenExecutionClient::stop() {
    stopping_.store(true, std::memory_order_relaxed);
    // ioc_.stop() prevents the refresh timer's handler from running; do
    // not touch token_refresh_timer_ here -- the timer lives on the I/O
    // thread and cancelling it from this (foreign) thread races with
    // scheduleTokenRefresh().
    ioc_.stop();
    background_tasks_.shutdown();
}

std::string KrakenExecutionClient::signedRestPost(const std::string& path,
                                                    const std::string& post_data_no_nonce) {
    try {
        namespace http = beast::http;
        net::io_context rest_ioc;
        ssl::context ctx(ssl::context::tlsv12_client);
        tcp::resolver resolver(rest_ioc);
        beast::ssl_stream<beast::tcp_stream> stream(rest_ioc, ctx);

        if (!SSL_set_tlsext_host_name(stream.native_handle(), "api.kraken.com")) {
            spdlog::error("[kraken-exec] SNI setup failed for {}", path);
            return {};
        }

        auto const results = resolver.resolve("api.kraken.com", "443");
        // Bound every blocking phase: shutdown() waits for these tasks,
        // so a hung socket must not turn into an indefinite shutdown.
        beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
        beast::get_lowest_layer(stream).connect(results);
        beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
        stream.handshake(ssl::stream_base::client);

        uint64_t nonce = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count());
        std::string post_data = "nonce=" + std::to_string(nonce);
        if (!post_data_no_nonce.empty()) post_data += "&" + post_data_no_nonce;

        // API-Sign = base64(HMAC-SHA512(base64_decode(secret),
        //                                path + SHA256(nonce + post_data)))
        std::string sha256_input = std::to_string(nonce) + post_data;
        std::string sha256_digest = crypto::sha256Raw(sha256_input);
        std::string hmac_input = path + sha256_digest;
        std::string decoded_secret = crypto::base64Decode(api_secret_);
        std::string api_sign = crypto::hmacSha512Base64(decoded_secret, hmac_input);

        http::request<http::string_body> req{http::verb::post, path, 11};
        req.set(http::field::host, "api.kraken.com");
        req.set(http::field::content_type, "application/x-www-form-urlencoded");
        req.set("API-Key", api_key_);
        req.set("API-Sign", api_sign);
        req.body() = post_data;
        req.prepare_payload();
        beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
        http::write(stream, req);

        beast::flat_buffer buf;
        http::response<http::string_body> res;
        beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
        http::read(stream, buf, res);

        beast::error_code ec;
        stream.shutdown(ec);

        if (res.result() != http::status::ok) {
            spdlog::error("[kraken-exec] {} failed: HTTP {}", path, res.result_int());
            return {};
        }
        return res.body();
    } catch (const std::exception& e) {
        spdlog::error("[kraken-exec] {} threw: {}", path, e.what());
        return {};
    }
}

void KrakenExecutionClient::fetchTokenAndConnect() {
    std::string body = signedRestPost("/0/private/GetWebSocketsToken", "");
    if (body.empty()) {
        scheduleReconnect();
        return;
    }

    try {
        std::string new_token = parseKrakenWsToken(body);
        if (new_token.empty()) {
            spdlog::error("[kraken-exec] GetWebSocketsToken response missing token or error");
            scheduleReconnect();
            return;
        }
        std::lock_guard lock(token_mutex_);
        token_ = std::move(new_token);
    } catch (const std::exception& e) {
        spdlog::error("[kraken-exec] failed to parse token response: {}", e.what());
        scheduleReconnect();
        return;
    }

    doConnect();
}

void KrakenExecutionClient::doConnect() {
    try {
        // Fresh transport per attempt; stale bytes from the previous
        // connection must not leak into the new one.
        buffer_.consume(buffer_.size());
        ws_.reset();
        ws_.emplace(ioc_, ssl_ctx_);

        auto const results = resolver_.resolve("ws-auth.kraken.com", "443");
        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        beast::get_lowest_layer(*ws_).connect(results);
        beast::get_lowest_layer(*ws_).socket().set_option(tcp::no_delay(true));

        if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), "ws-auth.kraken.com")) {
            spdlog::error("[kraken-exec] SNI setup failed");
            scheduleReconnect();
            return;
        }

        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        ws_->next_layer().handshake(ssl::stream_base::client);
        ws_->set_option(websocket::stream_base::decorator([](websocket::request_type& req) {
            req.set(beast::http::field::user_agent, "hft-scanner-exec/0.1");
        }));
        beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(10));
        ws_->handshake("ws-auth.kraken.com", "/v2");

        connected_.store(true, std::memory_order_relaxed);
        spdlog::info("[kraken-exec] connected (authenticated)");
        backoff_.reset();

        subscribeExecutions();
        scheduleTokenRefresh();
        // Do not let the handshake deadline leak into the long-lived read
        // loop (it would abort every connection after 10 seconds).
        beast::get_lowest_layer(*ws_).expires_never();
        doRead();
    } catch (const std::exception& e) {
        spdlog::error("[kraken-exec] connect failed: {}", e.what());
        scheduleReconnect();
    }
}

void KrakenExecutionClient::subscribeExecutions() {
    // Per Kraken's v2 executions channel: subscribing on the
    // authenticated socket streams order status/fill updates for this
    // account. snap_orders:false means we don't want a snapshot of
    // existing open orders on subscribe -- this client only cares about
    // orders it places itself going forward.
    std::string token;
    {
        std::lock_guard lock(token_mutex_);
        token = token_;
    }
    std::string sub = R"({"method":"subscribe","params":{"channel":"executions","token":")" +
                       token + R"(","snap_orders":false}})";
    try {
        ws_->write(net::buffer(sub));
        spdlog::info("[kraken-exec] subscribed to executions channel");
    } catch (const std::exception& e) {
        spdlog::error("[kraken-exec] failed to subscribe to executions: {}", e.what());
    }
}

void KrakenExecutionClient::doRead() {
    ws_->async_read(buffer_, [this](beast::error_code ec, std::size_t) {
        if (ec) {
            connected_.store(false, std::memory_order_relaxed);
            if (!stopping_.load(std::memory_order_relaxed)) {
                spdlog::warn("[kraken-exec] read error: {} -- reconnecting", ec.message());
                scheduleReconnect();
            }
            return;
        }

        auto data = beast::buffers_to_string(buffer_.data());
        buffer_.consume(buffer_.size());

        try {
            parseMessage(data);
        } catch (const std::exception& e) {
            spdlog::warn("[kraken-exec] failed to parse message: {}", e.what());
        }

        doRead();
    });
}

void KrakenExecutionClient::scheduleReconnect() {
    if (stopping_.load(std::memory_order_relaxed)) return;
    auto delay = backoff_.next();
    spdlog::info("[kraken-exec] reconnecting in {}ms", delay.count());
    auto timer = std::make_shared<net::steady_timer>(ioc_, delay);
    timer->async_wait([this, timer](beast::error_code) {
        if (stopping_.load(std::memory_order_relaxed)) return;
        // Token may have expired if this reconnect follows a long outage
        // (Kraken tokens are documented as valid for 15 minutes) --
        // re-fetching here rather than reusing token_ is deliberate.
        fetchTokenAndConnect();
    });
}

void KrakenExecutionClient::scheduleTokenRefresh(std::chrono::steady_clock::duration delay) {
    if (stopping_.load(std::memory_order_relaxed)) return;
    if (!token_refresh_timer_) token_refresh_timer_ = std::make_unique<net::steady_timer>(ioc_);
    token_refresh_timer_->expires_after(delay);
    token_refresh_timer_->async_wait([this](beast::error_code ec) {
        if (ec || stopping_.load(std::memory_order_relaxed)) return;
        refreshTokenAsync();
    });
}

void KrakenExecutionClient::refreshTokenAsync() {
    // GetWebSocketsToken is synchronous REST. Run it off the I/O thread so
    // the executions stream and its order updates never stall for a refresh.
    background_tasks_.run([this] {
        std::string body = signedRestPost("/0/private/GetWebSocketsToken", "");
        if (body.empty()) {
            // Deliberately a short retry here, NOT the normal 10-minute
            // cadence: the token expires 15 minutes after the *previous*
            // successful fetch, not from now. If this failure were
            // followed by the normal 10-minute wait, a single blip could
            // let the token expire before the next attempt ever fires
            // (e.g. fail at t=10min, next try scheduled for t=20min, but
            // the token from t=0 expires at t=15min). A short backoff
            // gets us several extra chances to refresh before that
            // 15-minute wall is reached.
            spdlog::error("[kraken-exec] proactive token refresh failed; retrying sooner "
                         "than the normal cadence so the 15-minute token expiry isn't missed");
            net::post(ioc_, [this] { scheduleTokenRefresh(std::chrono::seconds(30)); });
            return;
        }
        try {
            std::string new_token = parseKrakenWsToken(body);
            if (new_token.empty()) {
                spdlog::error("[kraken-exec] proactive token refresh returned no token");
                net::post(ioc_, [this] { scheduleTokenRefresh(std::chrono::seconds(30)); });
                return;
            }
            {
                std::lock_guard lock(token_mutex_);
                token_ = std::move(new_token);
            }
            spdlog::info("[kraken-exec] trading token refreshed proactively");
        } catch (const std::exception& e) {
            spdlog::error("[kraken-exec] proactive token refresh parse failed: {}", e.what());
            net::post(ioc_, [this] { scheduleTokenRefresh(std::chrono::seconds(30)); });
            return;
        }
        net::post(ioc_, [this] { scheduleTokenRefresh(); }); // success -- back to normal 10-min cadence
    });
}

void KrakenExecutionClient::sendCancelOrder(uint32_t userref) {
    net::post(ioc_, [this, userref] {
        if (!connected_.load(std::memory_order_relaxed)) return;
        std::string token;
        {
            std::lock_guard lock(token_mutex_);
            token = token_;
        }
        if (token.empty()) return;

        std::string json = buildKrakenCancelOrderJson(userref, token);
        try {
            ws_->write(net::buffer(json));
            spdlog::info("[kraken-exec] sent best-effort cancel for userref={}", userref);
        } catch (const std::exception& e) {
            spdlog::warn("[kraken-exec] failed to send cancel for userref={}: {}", userref,
                        e.what());
        }
    });
}

bool KrakenExecutionClient::placeMarketOrder(const std::string& client_order_id,
                                              const std::string& symbol, OrderSide side,
                                              double quantity) {
    if (!connected_.load(std::memory_order_relaxed)) {
        spdlog::error("[kraken-exec] placeMarketOrder({}) called while not connected",
                      client_order_id);
        return false;
    }

    uint32_t userref = allocateUserref(client_order_id);

    std::string token;
    {
        std::lock_guard lock(token_mutex_);
        token = token_;
    }
    if (token.empty()) return false;

    std::string json = buildKrakenAddOrderJson(userref, client_order_id, symbol, side, quantity, token);

    if (!writeOnIoThread(std::move(json))) {
        spdlog::error("[kraken-exec] failed to send add_order for {}", client_order_id);
        return false;
    }
    return true;
}

void KrakenExecutionClient::parseMessage(std::string_view payload) {
    if (auto add_order = parseKrakenAddOrderResponse(payload)) {
        std::string client_order_id = clientOrderIdForUserref(add_order->userref);
        if (client_order_id.empty()) return; // can't correlate -- nothing we can push

        if (!add_order->success) {
            pushEvent(OrderEvent{client_order_id, ExchangeId::Kraken, OrderState::Rejected, 0, 0,
                                  add_order->error});
        } else {
            pushEvent(OrderEvent{client_order_id, ExchangeId::Kraken, OrderState::Acknowledged, 0,
                                  0, ""});
        }
        return;
    }

    for (const auto& update : parseKrakenExecutionsMessage(payload)) {
        std::string client_order_id = clientOrderIdForUserref(update.userref);
        if (client_order_id.empty()) continue; // not one of ours (or an order we didn't place)
        pushEvent(OrderEvent{client_order_id, ExchangeId::Kraken, update.state, update.last_qty,
                              update.last_price, ""});
    }
}

void KrakenExecutionClient::queryOrderStatusAsync(const std::string& client_order_id,
                                                    const std::string& /*symbol*/) {
    uint32_t userref;
    {
        std::lock_guard lock(userref_map_mutex_);
        auto it = client_id_to_userref_.find(client_order_id);
        if (it == client_id_to_userref_.end()) {
            spdlog::error("[kraken-exec] queryOrderStatusAsync({}): no known userref -- "
                          "this should not happen since it's allocated synchronously in "
                          "placeMarketOrder()",
                          client_order_id);
            return;
        }
        userref = it->second;
    }

    background_tasks_.run([this, client_order_id, userref] {
        std::string userref_filter = "userref=" + std::to_string(userref);

        // Deliberately two separate, unambiguous calls (OpenOrders then
        // ClosedOrders) rather than QueryOrders -- Kraken's QueryOrders
        // docs show userref and txid used together in their example,
        // which leaves it unclear whether userref alone is sufficient
        // there, whereas OpenOrders/ClosedOrders are documented
        // (support.kraken.com's Advanced API FAQ) as filterable by
        // userref standalone.
        std::string open_body = signedRestPost("/0/private/OpenOrders", userref_filter);
        if (open_body.empty()) {
            spdlog::error("[kraken-exec] reconciliation: OpenOrders query failed for {}",
                          client_order_id);
            return; // inconclusive -- ExecutionEngine's secondary timeout will escalate
        }

        try {
            if (krakenOpenOrdersHasAnyOrder(open_body)) {
                spdlog::info("[kraken-exec] reconciliation: {} is genuinely still open on "
                             "Kraken's side -- leaving it to resolve normally",
                             client_order_id);
                return; // still pending -- not an event, just "still waiting"
            }
        } catch (const std::exception& e) {
            spdlog::error("[kraken-exec] reconciliation: failed to parse OpenOrders response "
                          "for {}: {}",
                          client_order_id, e.what());
            return;
        }

        // Not found in OpenOrders. Before concluding it's safe to treat
        // as never-happened, actively try to kill it first rather than
        // just assuming it's dead: OpenOrders is a listing snapshot, and
        // if this order was accepted moments ago there's a narrow window
        // where it's genuinely resting server-side but hasn't yet shown
        // up in that listing. If we skipped straight to "not found ->
        // safe", and the order was in fact still live, it could fill
        // later -- exactly the double-up risk this whole reconciliation
        // path exists to avoid. Sending cancel_order here either kills a
        // real resting order outright (in which case it'll show up in
        // ClosedOrders as canceled below, handled the same as any other
        // no-fill conclusion) or is a harmless no-op against an order
        // that truly never existed.
        sendCancelOrder(userref);
        std::this_thread::sleep_for(std::chrono::milliseconds(300));

        std::string closed_body = signedRestPost("/0/private/ClosedOrders", userref_filter);
        if (closed_body.empty()) {
            spdlog::error("[kraken-exec] reconciliation: ClosedOrders query failed for {}",
                          client_order_id);
            return;
        }

        try {
            auto closed = findKrakenClosedOrder(closed_body);
            if (!closed) {
                // Not found in OpenOrders or ClosedOrders at all --
                // Kraken never recorded this order (the add_order
                // request itself never reached the matching engine, or
                // was rejected before being recorded). Safe to treat as
                // never-happened.
                spdlog::warn("[kraken-exec] reconciliation: {} not found in Open or Closed "
                             "orders -- treating as never received",
                             client_order_id);
                pushEvent(OrderEvent{client_order_id, ExchangeId::Kraken, OrderState::Rejected, 0,
                                      0, "reconciled: order not found on exchange"});
                return;
            }

            if (closed->vol_exec > 0.0) {
                spdlog::warn("[kraken-exec] reconciliation: {} resolved to Filled "
                             "(vol_exec={}) -- ack/fill was likely dropped, not the order",
                             client_order_id, closed->vol_exec);
                pushEvent(OrderEvent{client_order_id, ExchangeId::Kraken, OrderState::Filled,
                                      closed->vol_exec, closed->price, ""});
            } else {
                spdlog::warn("[kraken-exec] reconciliation: {} resolved to Canceled/no-fill "
                             "(status={})",
                             client_order_id, closed->status);
                pushEvent(OrderEvent{client_order_id, ExchangeId::Kraken, OrderState::Canceled, 0,
                                      0, "reconciled: " + closed->status});
            }
        } catch (const std::exception& e) {
            spdlog::error("[kraken-exec] reconciliation: failed to parse ClosedOrders response "
                          "for {}: {}",
                          client_order_id, e.what());
        }
    });
}

void KrakenExecutionClient::queryBalancesAsync(const std::string& base_asset,
                                                const std::string& quote_asset,
                                                BalanceCallback callback) {
    // Copy the callback so the caller still gets a failure notification if
    // shutdown has already begun and run() refuses the task.
    const bool started = background_tasks_.run([this, base_asset, quote_asset, callback] {
        const std::string body = signedRestPost("/0/private/Balance", "");
        if (body.empty()) {
            callback(std::nullopt);
            return;
        }
        try {
            auto parsed = parseKrakenBalancePair(body, base_asset, quote_asset);
            if (!parsed) {
                spdlog::error("[inventory] Kraken Balance did not include {} / {}", base_asset,
                              quote_asset);
                callback(std::nullopt);
                return;
            }
            VenueBalance balance;
            balance.base_available = parsed->base_available;
            balance.quote_available = parsed->quote_available;
            balance.observed_at = std::chrono::steady_clock::now();
            callback(balance);
        } catch (const std::exception& e) {
            spdlog::error("[inventory] Kraken account reconciliation threw: {}", e.what());
            callback(std::nullopt);
        }
    });
    if (!started) {
        callback(std::nullopt);
    }
}

} // namespace hft
