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
    return R"({"method":"subscribe","params":{"channel":"book","symbol":[")" +
           symbol_ + R"("],"depth":10}})";
}

void KrakenClient::parseMessage(std::string_view payload) {
    simdjson::padded_string padded(payload);
    simdjson::ondemand::document doc = json_parser_.iterate(padded);

    // Ignore subscription ack / heartbeat / status frames -- only
    // "channel":"book" snapshot/update messages carry a "data" array.
    std::string_view channel;
    if (doc["channel"].get(channel) != simdjson::SUCCESS || channel != "book") {
        return;
    }

    std::string_view type;
    if (doc["type"].get(type) != simdjson::SUCCESS) return;

    uint64_t seq = ++local_seq_;

    for (auto entry : doc["data"]) {
        uint32_t checksum = 0;
        bool has_checksum = entry["checksum"].get(checksum) == simdjson::SUCCESS;

        if (type == "snapshot") {
            // Kraken's snapshot message already carries the full top-N
            // book, not a diff -- build a SnapshotData directly instead
            // of routing through OrderBook's Delta buffering path.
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

        // Collect this message's level changes so we can flag the
        // checksum on the *last* one pushed -- ArbitrageEngine validates
        // once all of a message's levels have been applied, per Kraken's
        // "process all price level updates before calculating checksum"
        // rule.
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
