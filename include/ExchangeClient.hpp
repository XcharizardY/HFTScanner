#pragma once

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <concurrentqueue.h>
#include <simdjson.h>

#include <memory>
#include <atomic>
#include <optional>
#include <string>

#include "Backoff.hpp"
#include "MarketEvent.hpp"

namespace hft {

class FrameRecorder;

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = net::ip::tcp;

// Owns one exchange's WebSocket connection and its own I/O thread.
// Parses inbound delta messages with simdjson and pushes MarketEvents
// into a shared lock-free queue for the strategy thread to consume.
//
// This base class handles the transport (TLS handshake, WS handshake,
// async read loop, reconnect-on-error). Exchange-specific wire formats
// are implemented in parseMessage() overrides / derived classes
// (BinanceClient, KrakenClient) -- see ExchangeClient.cpp for the
// reference implementations and where to check each exchange's current
// API docs, since message schemas do change.
class ExchangeClient {
public:
    ExchangeClient(ExchangeId id,
                   std::string host,
                   std::string port,
                   std::string target,
                   moodycamel::ConcurrentQueue<MarketEvent>& out_queue,
                   std::shared_ptr<FrameRecorder> recorder = {});

    virtual ~ExchangeClient() = default;

    // Blocks the calling thread running the io_context; intended to be
    // the entry point of a dedicated std::thread per exchange.
    void run();

    virtual void stop();

    // Thread-safe: may be called from the strategy thread (e.g. when
    // OrderBook::needsResync() is observed). Posts the actual
    // close/reconnect onto this client's own io_context rather than
    // touching the socket from a foreign thread.
    void forceReconnect();

protected:
    // Parse a single text WebSocket frame into zero or more MarketEvents
    // and push them to out_queue_. Implemented per-exchange.
    virtual void parseMessage(std::string_view payload) = 0;

    // Optional subscription frame sent immediately after the WS handshake
    // completes (e.g. Kraken's {"method":"subscribe",...}). Return an
    // empty string if the exchange doesn't need one (e.g. Binance, which
    // encodes the stream/symbol in the URL path instead).
    virtual std::string subscriptionMessage() const { return {}; }

    // Called once the WS handshake (and subscription, if any) has
    // completed successfully. Binance uses this to kick off its REST
    // snapshot fetch; Kraken doesn't need to override it since its
    // snapshot arrives as the first message on the socket itself.
    virtual void onConnected() {}

    // Thread-safe: safe to poll from a derived class's own background
    // thread (e.g. BinanceClient's tracked snapshot-fetch-with-retry
    // task) to know when to give up retrying because the client is
    // shutting down.
    bool isStopping() const { return stopping_.load(std::memory_order_relaxed); }

    void pushEvent(Side side, double price, double size,
                   uint64_t first_update_id, uint64_t final_update_id,
                   bool has_checksum = false, uint32_t expected_checksum = 0);
    void pushSnapshot(std::shared_ptr<SnapshotData> snapshot,
                       bool has_checksum = false, uint32_t expected_checksum = 0);

    ExchangeId id_;
    moodycamel::ConcurrentQueue<MarketEvent>& out_queue_;

    // Reused across messages: simdjson::ondemand::parser owns internal
    // scratch buffers that are expensive to reallocate per-message.
    // Derived classes' parseMessage() should call json_parser_.iterate(...)
    // rather than constructing a local parser.
    simdjson::ondemand::parser json_parser_;

private:
    void doConnect();
    void doHandshake();
    void doRead();
    void scheduleReconnect();

    std::string host_;
    std::string port_;
    std::string target_;

    net::io_context ioc_;
    ssl::context ssl_ctx_{ssl::context::tlsv12_client};
    tcp::resolver resolver_{ioc_};

    // Recreated on every connect. A Beast websocket stream (and its
    // underlying SSL stream) cannot be reused for a new connection after a
    // read error: the old TCP socket is still open and the SSL object is
    // still in its established state, so reconnecting in place fails with
    // already_connected / a broken TLS handshake. Reconstructing it per
    // attempt is the supported pattern.
    std::optional<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws_;

    beast::flat_buffer buffer_;

    // Confined to this client's I/O thread. pushEvent()/pushSnapshot() copy
    // these samples into each queue element for downstream cycle telemetry.
    uint64_t current_ingress_cycles_ = 0;
    std::shared_ptr<FrameRecorder> recorder_;

    ReconnectBackoff backoff_;

    std::atomic<bool> stopping_{false};
};

} // namespace hft
