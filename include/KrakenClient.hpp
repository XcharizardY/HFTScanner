#pragma once

#include "ExchangeClient.hpp"

namespace hft {

// Kraken WebSocket v2 book channel: wss://ws.kraken.com/v2
// Subscription: {"method":"subscribe","params":{"channel":"book","symbol":["BTC/USD"],"depth":1000}}
//
// Unlike Binance, Kraken sends a full "type":"snapshot" message as the
// first message after subscribing -- no separate REST call needed.
// Subsequent messages are "type":"update" with only the changed levels.
// Both snapshot and update messages carry a per-book-entry "checksum"
// (CRC32 over the top 10 price levels) that KrakenChecksum.hpp validates.
//
// Kraken has no Binance-style U/u sequence pair; this client uses a local
// incrementing counter for both first_update_id and final_update_id per
// message, which is a valid "only apply if newer" guard only because
// messages arrive in order on a single WS connection -- see the
// first_update_id/final_update_id comment in MarketEvent.hpp.
class KrakenClient : public ExchangeClient {
public:
    // BTC/USD's actual price/qty decimal precision on Kraken -- kept here
    // ONLY as documentation of the historically-correct values. The
    // checksum validation path (ArbitrageEngine::validateChecksumIfPresent)
    // no longer reads these constants: it uses
    // ArbitrageEngine::Config::kraken_rules.price_decimals/qty_decimals,
    // which TradingRulesLoader populates from a live fetch of Kraken's
    // AssetPairs endpoint at startup (falling back to these same values,
    // 1/8, only if that fetch fails -- see TradingRules.hpp). Do not wire
    // anything new to these constants directly; update the live-fetch
    // path instead if precision handling needs to change, or these two
    // sources of truth will silently drift apart.
    static constexpr int kPriceDecimals = 1;
    static constexpr int kQtyDecimals = 8;

    KrakenClient(std::string symbol,
                 moodycamel::ConcurrentQueue<MarketEvent>& out_queue,
                 std::shared_ptr<FrameRecorder> recorder = {});

protected:
    void parseMessage(std::string_view payload) override;
    std::string subscriptionMessage() const override;

private:
    std::string symbol_;
    uint64_t local_seq_ = 0;
};

} // namespace hft
