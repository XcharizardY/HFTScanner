#include "ExchangeClient.hpp"

#include <spdlog/spdlog.h>

#include <chrono>
#include <thread>

#include "Latency.hpp"
#include "MarketReplay.hpp"

namespace hft {

ExchangeClient::ExchangeClient(ExchangeId id,
                                std::string host,
                                std::string port,
                                std::string target,
                                moodycamel::ConcurrentQueue<MarketEvent>& out_queue,
                                std::shared_ptr<FrameRecorder> recorder)
    : id_(id),
      out_queue_(out_queue),
      host_(std::move(host)),
      port_(std::move(port)),
      target_(std::move(target)),
      recorder_(std::move(recorder)) {}

void ExchangeClient::pushEvent(Side side, double price, double size,
                                uint64_t first_update_id, uint64_t final_update_id,
                                bool has_checksum, uint32_t expected_checksum) {
    // MarketEvent's Delta variant is trivially-copyable; enqueue is
    // allocation-free on the steady-state path (moodycamel pre-allocates
    // blocks).
    MarketEvent ev;
    ev.exchange = id_;
    ev.type = EventType::Delta;
    ev.side = side;
    ev.price = price;
    ev.size = size;
    ev.first_update_id = first_update_id;
    ev.final_update_id = final_update_id;
    ev.has_checksum = has_checksum;
    ev.expected_checksum = expected_checksum;
    ev.timing.ingress_cycles = current_ingress_cycles_;
    ev.timing.parsed_cycles = readCycleCounter();
    out_queue_.enqueue(std::move(ev));
}

void ExchangeClient::pushSnapshot(std::shared_ptr<SnapshotData> snapshot,
                                   bool has_checksum, uint32_t expected_checksum) {
    MarketEvent ev;
    ev.exchange = id_;
    ev.type = EventType::Snapshot;
    ev.has_checksum = has_checksum;
    ev.expected_checksum = expected_checksum;
    ev.snapshot = std::move(snapshot);
    ev.timing.ingress_cycles = current_ingress_cycles_;
    ev.timing.parsed_cycles = readCycleCounter();
    out_queue_.enqueue(std::move(ev));
}

void ExchangeClient::forceReconnect() {
    // Called from the strategy thread; hop onto this client's own
    // io_context before touching ws_/ioc_ state.
    net::post(ioc_, [this] {
        spdlog::warn("[{}] forced reconnect (resync required)", host_);
        beast::error_code ec;
        beast::get_lowest_layer(ws_).socket().close(ec);
        scheduleReconnect();
    });
}

void ExchangeClient::run() {
    doConnect();
    ioc_.run();
}

void ExchangeClient::stop() {
    stopping_ = true;
    ioc_.stop();
}

void ExchangeClient::doConnect() {
    auto const results = resolver_.resolve(host_, port_);

    beast::get_lowest_layer(ws_).connect(results);
    beast::get_lowest_layer(ws_).socket().set_option(tcp::no_delay(true));

    if (!SSL_set_tlsext_host_name(ws_.next_layer().native_handle(), host_.c_str())) {
        spdlog::error("[{}] SSL_set_tlsext_host_name failed", host_);
        scheduleReconnect();
        return;
    }

    doHandshake();
}

void ExchangeClient::doHandshake() {
    ws_.next_layer().handshake(ssl::stream_base::client);

    ws_.set_option(websocket::stream_base::decorator([](websocket::request_type& req) {
        req.set(beast::http::field::user_agent, "hft-scanner/0.1");
    }));

    ws_.handshake(host_, target_);

    spdlog::info("[{}] WebSocket connected, target={}", host_, target_);
    backoff_.reset(); // connection confirmed live -- next failure starts from the base delay again

    if (auto sub = subscriptionMessage(); !sub.empty()) {
        ws_.write(net::buffer(sub));
        spdlog::info("[{}] sent subscription: {}", host_, sub);
    }

    onConnected();

    doRead();
}

void ExchangeClient::doRead() {
    ws_.async_read(buffer_, [this](beast::error_code ec, std::size_t) {
        current_ingress_cycles_ = readCycleCounter();
        if (ec) {
            if (!stopping_) {
                spdlog::warn("[{}] read error: {} -- reconnecting", host_, ec.message());
                scheduleReconnect();
            }
            return;
        }

        auto data = beast::buffers_to_string(buffer_.data());
        buffer_.consume(buffer_.size());
        if (recorder_) recorder_->record(id_, data);

        try {
            parseMessage(data);
        } catch (const std::exception& e) {
            spdlog::warn("[{}] failed to parse message: {}", host_, e.what());
        }

        doRead();
    });
}

void ExchangeClient::scheduleReconnect() {
    if (stopping_) return;

    auto delay = backoff_.next();
    spdlog::info("[{}] reconnecting in {}ms", host_, delay.count());
    auto timer = std::make_shared<net::steady_timer>(ioc_, delay);
    timer->async_wait([this, timer](beast::error_code) {
        if (stopping_) return;
        try {
            doConnect();
        } catch (const std::exception& e) {
            spdlog::error("[{}] reconnect failed: {}", host_, e.what());
            scheduleReconnect();
        }
    });
}

} // namespace hft
