#include "BinanceClient.hpp"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <thread>

#include "Backoff.hpp"
#include "FastParse.hpp"

namespace hft {

namespace {
namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = net::ip::tcp;

std::string toUpper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::toupper(c); });
    return s;
}

// Extracts "BTCUSDT" out of a stream path like "btcusdt@depth".
std::string extractSymbol(const std::string& stream_path) {
    auto at = stream_path.find('@');
    return toUpper(at == std::string::npos ? stream_path : stream_path.substr(0, at));
}
} // namespace

BinanceClient::BinanceClient(std::string symbol,
                             moodycamel::ConcurrentQueue<MarketEvent>& out_queue,
                             std::shared_ptr<FrameRecorder> recorder,
                             bool use_testnet)
    : ExchangeClient(ExchangeId::Binance,
                     use_testnet ? "stream.testnet.binance.vision" : "stream.binance.com",
                     use_testnet ? "443" : "9443",
                     "/ws/" + symbol,
                     out_queue,
                     std::move(recorder)),
      symbol_upper_(extractSymbol(symbol)),
      use_testnet_(use_testnet) {
    if (use_testnet_) {
        spdlog::warn("[binance] market data client using TESTNET "
                     "(stream.testnet.binance.vision / testnet.binance.vision)");
    }
}

void BinanceClient::onConnected() {
    fetchSnapshotAsync();
}

void BinanceClient::stop() {
    ExchangeClient::stop();
    background_tasks_.shutdown();
}

void BinanceClient::fetchSnapshotAsync() {
    // Fires at most once per (re)connect. Runs on a tracked background
    // thread (BackgroundTasks) rather than a detached one so stop() can
    // wait for it: a detached fetch could otherwise still be reading
    // use_testnet_/symbol_upper_ after this client is destroyed.
    //
    // Retries with backoff on failure (HTTP error, e.g. a 429 rate limit,
    // or a thrown exception) rather than giving up after one attempt: a
    // single failed snapshot fetch used to leave the book stuck in
    // Buffering until the delta buffer filled and forced a disconnect --
    // slow, and wasteful of everything buffered in the meantime. Bounded
    // by isStopping() so this doesn't retry forever into a shutdown.
    background_tasks_.run([this] {
        ReconnectBackoff backoff(std::chrono::milliseconds(500), std::chrono::seconds(30));
        while (!isStopping()) {
            bool success = false;
            try {
                net::io_context ioc;
                ssl::context ctx(ssl::context::tlsv12_client);
                tcp::resolver resolver(ioc);
                beast::ssl_stream<beast::tcp_stream> stream(ioc, ctx);

                std::string rest_host = use_testnet_ ? "testnet.binance.vision" : "api.binance.com";
                if (!SSL_set_tlsext_host_name(stream.native_handle(), rest_host.c_str())) {
                    spdlog::error("[binance-rest] SSL SNI setup failed");
                } else {
                    auto const results = resolver.resolve(rest_host, "443");
                    // Bound every blocking phase: stop() waits for this
                    // task, so a hung socket must not stall shutdown.
                    beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
                    beast::get_lowest_layer(stream).connect(results);
                    beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
                    stream.handshake(ssl::stream_base::client);

                    std::string target = "/api/v3/depth?symbol=" + symbol_upper_ + "&limit=1000";
                    http::request<http::string_body> req{http::verb::get, target, 11};
                    req.set(http::field::host, rest_host);
                    req.set(http::field::user_agent, "hft-scanner/0.1");

                    beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
                    http::write(stream, req);

                    beast::flat_buffer buffer;
                    http::response<http::string_body> res;
                    beast::get_lowest_layer(stream).expires_after(std::chrono::seconds(10));
                    http::read(stream, buffer, res);

                    if (res.result() != http::status::ok) {
                        // HTTP 429 (rate limited) is the case that
                        // originally motivated this retry loop, but any
                        // non-200 is handled the same way: back off and
                        // try again rather than leaving the book stuck.
                        spdlog::error("[binance-rest] depth snapshot request failed: {} -- "
                                      "will retry",
                                      res.result_int());
                    } else {
                        simdjson::padded_string padded(res.body());
                        simdjson::ondemand::parser parser;
                        simdjson::ondemand::document doc = parser.iterate(padded);

                        auto snapshot = std::make_shared<SnapshotData>();
                        snapshot->last_update_id =
                            static_cast<uint64_t>(doc["lastUpdateId"].get_int64());

                        for (auto entry : doc["bids"]) {
                            auto arr = entry.get_array();
                            auto it = arr.begin();
                            double price = parseDouble((*it).get_string().value());
                            ++it;
                            double size = parseDouble((*it).get_string().value());
                            snapshot->bids.push_back(BookLevel{price, size});
                        }

                        for (auto entry : doc["asks"]) {
                            auto arr = entry.get_array();
                            auto it = arr.begin();
                            double price = parseDouble((*it).get_string().value());
                            ++it;
                            double size = parseDouble((*it).get_string().value());
                            snapshot->asks.push_back(BookLevel{price, size});
                        }

                        spdlog::info(
                            "[binance-rest] snapshot fetched: lastUpdateId={} bids={} asks={}",
                            snapshot->last_update_id, snapshot->bids.size(),
                            snapshot->asks.size());

                        pushSnapshot(std::move(snapshot));
                        success = true;
                    }
                    beast::error_code ec;
                    stream.shutdown(ec); // ignore shutdown errors, response already consumed
                }
            } catch (const std::exception& e) {
                spdlog::error("[binance-rest] snapshot fetch failed: {} -- will retry", e.what());
            }

            if (success) break;
            if (isStopping()) break;

            auto delay = backoff.next();
            spdlog::info("[binance-rest] retrying snapshot fetch in {}ms", delay.count());
            // Sleep in short slices so stop() doesn't have to wait out a
            // backoff of up to 30 seconds.
            const auto deadline = std::chrono::steady_clock::now() + delay;
            while (!isStopping()) {
                const auto remaining = deadline - std::chrono::steady_clock::now();
                if (remaining <= std::chrono::milliseconds::zero()) break;
                std::this_thread::sleep_for(std::min(
                    std::chrono::duration_cast<std::chrono::milliseconds>(remaining),
                    std::chrono::milliseconds(50)));
            }
        }
    });
}

void BinanceClient::parseMessage(std::string_view payload) {
    simdjson::padded_string padded(payload);
    simdjson::ondemand::document doc = json_parser_.iterate(padded);

    uint64_t first_update_id = static_cast<uint64_t>(doc["U"].get_int64());
    uint64_t final_update_id = static_cast<uint64_t>(doc["u"].get_int64());

    for (auto entry : doc["b"]) {
        auto arr = entry.get_array();
        auto it = arr.begin();
        double price = parseDouble((*it).get_string().value());
        ++it;
        double size = parseDouble((*it).get_string().value());
        pushEvent(Side::Bid, price, size, first_update_id, final_update_id);
    }

    for (auto entry : doc["a"]) {
        auto arr = entry.get_array();
        auto it = arr.begin();
        double price = parseDouble((*it).get_string().value());
        ++it;
        double size = parseDouble((*it).get_string().value());
        pushEvent(Side::Ask, price, size, first_update_id, final_update_id);
    }
}

} // namespace hft