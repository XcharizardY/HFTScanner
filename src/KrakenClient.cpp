#include "KrakenClient.hpp"
#include <spdlog/spdlog.h>

namespace hft {

KrakenClient::KrakenClient(std::string symbol,
                           moodycamel::ConcurrentQueue<MarketEvent>& out_queue,
                           std::shared_ptr<FrameRecorder> recorder)
    : ExchangeClient(ExchangeId::Kraken, "ws.kraken.com", "443", "/v2", out_queue,
                     std::move(recorder)),
      symbol_(std::move(symbol)) {}

std::string KrakenClient::subscriptionMessage() const {
    // Upgraded from depth: 10 to depth: 1000 to prevent out-of-bounds stale levels
    // from sliding back into the checksum range.
    return R"({"method":"subscribe","params":{"channel":"book","symbol":[")" +
           symbol_ + R"("],"depth":1000}})";
}

void KrakenClient::parseMessage(std::string_view payload) {
    simdjson::padded_string padded(payload);
    simdjson::ondemand::document doc = json_parser_.iterate(padded);

    std::string_view channel;
    if (doc["channel"].get(channel) != simdjson::SUCCESS || channel != "book") {
        return;
    }

    std::string_view type;
    if (doc["type"].get(type) != simdjson::SUCCESS) return;

    uint64_t seq = ++local_seq_;

    for (auto entry : doc["data"]) {
        uint64_t checksum_raw = 0;
        bool has_checksum = entry["checksum"].get(checksum_raw) == simdjson::SUCCESS;
        uint32_t checksum = static_cast<uint32_t>(checksum_raw);

        if (type == "snapshot") {
            auto snapshot = std::make_shared<SnapshotData>();

            if (entry["bids"].error() == simdjson::SUCCESS) {
                for (auto level : entry["bids"]) {
                    double price = level["price"].get_double();
                    double qty = level["qty"].get_double();
                    snapshot->bids.push_back(BookLevel{price, qty});
                }
            }

            if (entry["asks"].error() == simdjson::SUCCESS) {
                for (auto level : entry["asks"]) {
                    double price = level["price"].get_double();
                    double qty = level["qty"].get_double();
                    snapshot->asks.push_back(BookLevel{price, qty});
                }
            }

            snapshot->last_update_id = seq;
            pushSnapshot(std::move(snapshot), has_checksum, checksum);
            continue;
        }

        if (type != "update") continue;

        struct PendingLevel { Side side; double price; double qty; };
        std::vector<PendingLevel> levels;

        if (entry["bids"].error() == simdjson::SUCCESS) {
            for (auto level : entry["bids"]) {
                double price = level["price"].get_double();
                double qty = level["qty"].get_double();
                levels.push_back({Side::Bid, price, qty});
            }
        }

        if (entry["asks"].error() == simdjson::SUCCESS) {
            for (auto level : entry["asks"]) {
                double price = level["price"].get_double();
                double qty = level["qty"].get_double();
                levels.push_back({Side::Ask, price, qty});
            }
        }

        for (size_t i = 0; i < levels.size(); ++i) {
            bool is_last = (i + 1 == levels.size());
            pushEvent(levels[i].side, levels[i].price, levels[i].qty, seq, seq,
                      is_last && has_checksum, checksum);
        }
    }
}

} // namespace hft