#pragma once

#include <atomic>
#include <boost/asio/io_context.hpp>
#include <chrono>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <concurrentqueue.h>
#include <cstdint>
#include <mutex>
#include <memory>
#include <optional>
#include <simdjson.h>
#include <string>
#include <unordered_map>

#include "Backoff.hpp"
#include "BackgroundTasks.hpp"
#include "IExecutionClient.hpp"
#include "OrderEvent.hpp"

namespace hft {

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = net::ip::tcp;

// Kraken's private trading connection: wss://ws-auth.kraken.com/v2,
// method "add_order", authenticated via a short-lived token (not the API
// key/secret directly) obtained from the REST endpoint
// POST /0/private/GetWebSocketsToken.
//
// Correlation ID scheme -- important, and previously wrong in an earlier
// pass of this file: Kraken's `order_userref` field is a **32-bit signed
// integer**, not an arbitrary string (confirmed against Kraken's docs --
// their own examples all show it as a bare number, e.g.
// "userref":38695724). Passing our string client_order_id into it would
// fail against a live connection. Kraken separately supports `cl_ord_id`
// as a free-form string field, semantically equivalent to Binance's
// `newClientOrderId`.
//
// So this client tracks BOTH: a locally-generated incrementing uint32_t
// (`userref_`) sent as `order_userref`, used as the correlation key for
// REST reconciliation (OpenOrders/ClosedOrders filter cleanly on it, and
// -- critically -- we know it before sending, so it's still usable for
// reconciliation even if the WS ack itself was dropped), plus our string
// client_order_id sent as `cl_ord_id` for readability and for matching
// incoming WS messages that echo it back.
//
// IMPORTANT -- read before using with a live key, same caveats as
// BinanceExecutionClient:
//   - api_key/api_secret sourced from environment variables by the
//     caller, never hardcoded.
//   - Field names for add_order / executions-channel / OpenOrders /
//     ClosedOrders follow Kraken's documented shapes as verified during
//     development, but this has not been exercised against a live
//     connection from here -- validate against Kraken's demo/sandbox
//     environment before this touches a funded account.
//   - The REST token fetch and REST reconciliation queries both run
//     synchronously on dedicated background threads, never on this
//     client's own io_context -- same "never block the WS read loop with
//     a blocking HTTP call" rule as BinanceClient's snapshot fetch.
class KrakenExecutionClient : public IExecutionClient {
public:
    KrakenExecutionClient(std::string api_key, std::string api_secret,
                           moodycamel::ConcurrentQueue<OrderEvent>& out_queue);

    void run();
    void stop();

    bool placeMarketOrder(const std::string& client_order_id, const std::string& symbol,
                           OrderSide side, double quantity) override;
    void queryOrderStatusAsync(const std::string& client_order_id,
                                const std::string& symbol) override;
    void queryBalancesAsync(const std::string& base_asset, const std::string& quote_asset,
                            BalanceCallback callback) override;

private:
    void fetchTokenAndConnect();
    void doConnect();
    void subscribeExecutions();
    void doRead();
    void scheduleReconnect();
    void scheduleTokenRefresh(std::chrono::steady_clock::duration delay = std::chrono::minutes(10));
    void refreshTokenAsync();
    void parseMessage(std::string_view payload);
    void pushEvent(OrderEvent ev);

    // Marshals a WebSocket text frame onto ioc_'s thread (the only thread
    // allowed to touch ws_, which doConnect() replaces on reconnect) and
    // waits a bounded time for the write result.
    bool writeOnIoThread(std::string payload);

    // Fire-and-forget best-effort cancel, posted onto this client's own
    // io_context (ws_.write() is not safe to call from a foreign thread
    // concurrently with the read loop / other writes). Used by
    // queryOrderStatusAsync() as a defense-in-depth step before
    // concluding an order was never received: rather than just *assuming*
    // it's safe to treat as dead, this actively tries to kill it first,
    // closing the narrow race where it was actually still resting and
    // about to fill. See queryOrderStatusAsync() for the full reasoning.
    void sendCancelOrder(uint32_t userref);

    // Shared by GetWebSocketsToken, OpenOrders, and ClosedOrders -- all
    // are signed POSTs to api.kraken.com with the same API-Sign scheme.
    // Runs synchronously on the calling thread; callers are responsible
    // for making sure that's a background thread, not this client's
    // io_context thread. Returns the raw response body, or empty string
    // on failure (logged internally).
    std::string signedRestPost(const std::string& path, const std::string& post_data_no_nonce);

    uint32_t allocateUserref(const std::string& client_order_id);
    std::string clientOrderIdForUserref(uint32_t userref);

    std::string api_key_;
    std::string api_secret_;
    moodycamel::ConcurrentQueue<OrderEvent>& out_queue_;

    net::io_context ioc_;
    ssl::context ssl_ctx_{ssl::context::tlsv12_client};
    tcp::resolver resolver_{ioc_};
    // Rebuilt per connection attempt; see ExchangeClient.hpp for why a
    // websocket/SSL stream cannot be reused after a read error.
    std::optional<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws_;
    beast::flat_buffer buffer_;

    // A token is accepted for 15 minutes by Kraken. Refresh it every 10
    // minutes and keep the authenticated socket alive; order requests use
    // the latest token under this mutex.
    std::mutex token_mutex_;
    std::string token_;
    std::unique_ptr<net::steady_timer> token_refresh_timer_;

    std::atomic<uint32_t> next_userref_{1};
    std::mutex userref_map_mutex_;
    std::unordered_map<std::string, uint32_t> client_id_to_userref_;
    std::unordered_map<uint32_t, std::string> userref_to_client_id_;

    ReconnectBackoff backoff_;

    // Read from the I/O thread and the REST/token-refresh background
    // threads; must be atomic.
    std::atomic<bool> stopping_{false};
    std::atomic<bool> connected_{false};

    // Declared last so it is destroyed first; shutdown waits for in-flight
    // token-refresh/reconciliation/balance tasks before the members they
    // use are destroyed.
    BackgroundTasks background_tasks_;
};

} // namespace hft
