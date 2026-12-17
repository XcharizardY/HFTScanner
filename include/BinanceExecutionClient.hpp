#pragma once

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <concurrentqueue.h>
#include <atomic>
#include <mutex>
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

// Binance's WebSocket Trading API: wss://ws-api.binance.com:443/ws-api/v3,
// method "order.place". HMAC-SHA256 signing per Binance's documented
// scheme: all params except `signature` sorted alphabetically by name,
// joined as "k=v&k=v...", HMAC'd with the API secret, hex-encoded.
//
// IMPORTANT -- read before using with a live key:
//   - api_key/api_secret are taken as constructor params, expected to be
//     sourced from environment variables by the caller (main.cpp). Never
//     hardcode them or paste them into a chat/prompt.
//   - This client requests "newOrderRespType":"FULL" so fill info comes
//     back synchronously in the order.place response, avoiding the need
//     for a separate listenKey-based User Data Stream in this scaffold.
//     That's a reasonable simplification for market orders (which
//     resolve immediately) but means slower state changes on a
//     resting order would be invisible -- a listenKey stream is the
//     real fix if you add non-market order types.
//   - Exact response field names (status/executedQty/
//     cummulativeQuoteQty/fills) follow Binance's long-documented REST
//     order response shape, which their docs state the WebSocket API
//     mirrors -- verify against https://developers.binance.com/docs/
//     binance-spot-api-docs/websocket-api/trading-requests and ideally
//     against the SPOT Testnet (wss://ws-api.testnet.binance.vision/
//     ws-api/v3) before pointing this at a funded account.
class BinanceExecutionClient : public IExecutionClient {
public:
    BinanceExecutionClient(std::string api_key, std::string api_secret,
                            moodycamel::ConcurrentQueue<OrderEvent>& out_queue,
                            bool use_testnet = false);

    void run();
    void stop();

    bool placeMarketOrder(const std::string& client_order_id, const std::string& symbol,
                           OrderSide side, double quantity) override;
    void queryOrderStatusAsync(const std::string& client_order_id,
                                const std::string& symbol) override;
    void queryBalancesAsync(const std::string& base_asset, const std::string& quote_asset,
                            BalanceCallback callback) override;

private:
    void doConnect();
    void doRead();
    void scheduleReconnect();
    void parseMessage(std::string_view payload);
    void pushEvent(OrderEvent ev);
    // Marshals a WebSocket text frame onto ioc_'s thread (the only thread
    // allowed to touch ws_, which doConnect() replaces on reconnect) and
    // waits a bounded time for the write result.
    bool writeOnIoThread(std::string payload);

    std::string api_key_;
    std::string api_secret_;
    moodycamel::ConcurrentQueue<OrderEvent>& out_queue_;

    net::io_context ioc_;
    ssl::context ssl_ctx_{ssl::context::tlsv12_client};
    tcp::resolver resolver_{ioc_};
    std::optional<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws_;
    beast::flat_buffer buffer_;
    simdjson::ondemand::parser json_parser_;

    // Maps the WS envelope request "id" (a UUID we generate per request)
    // to our client_order_id, since Binance's error responses only echo
    // the envelope id, not clientOrderId.
    std::mutex request_map_mutex_;
    std::unordered_map<std::string, std::string> request_id_to_client_order_id_;

    ReconnectBackoff backoff_;

    // Testnet uses ws-api.testnet.binance.vision (WS trading) and
    // testnet.binance.vision (REST reconciliation/balance queries) in
    // place of the production hosts -- see BinanceClient for the
    // market-data-side equivalent and the docs this was verified against.
    bool use_testnet_;

    std::atomic<bool> stopping_{false};
    std::atomic<bool> connected_{false};

    // Declared last so it is destroyed first; shutdown waits for any
    // in-flight REST reconciliation/balance task before the members those
    // tasks use are destroyed.
    BackgroundTasks background_tasks_;
};

} // namespace hft
