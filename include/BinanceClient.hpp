#pragma once

#include "BackgroundTasks.hpp"
#include "ExchangeClient.hpp"

namespace hft {

// Binance combined depth-diff stream: wss://stream.binance.com:9443/ws/<symbol>@depth
//
// Each message looks like:
// {
//   "e": "depthUpdate", "E": 123456789, "s": "BTCUSDT",
//   "U": 157, "u": 160,
//   "b": [["0.0024","10"], ...],   // bids to update
//   "a": [["0.0026","100"], ...]   // asks to update
// }
//
// NOTE: verify field names/stream path against current Binance docs before
// going live -- exchange APIs change.
//
// Sync flow: onConnected() fires a REST GET to /api/v3/depth on a
// dedicated background thread (not this client's io_context -- a
// blocking synchronous HTTP call on the same io_context that's supposed
// to be async-reading the WebSocket would stall the read loop and risk
// Binance dropping the connection if the OS recv buffer fills). The
// fetched snapshot is pushed onto the shared queue as a Snapshot
// MarketEvent so it's applied by the strategy thread in the same order
// as the deltas it buffered while waiting.
class BinanceClient : public ExchangeClient {
public:
    BinanceClient(std::string symbol,
                  moodycamel::ConcurrentQueue<MarketEvent>& out_queue,
                  std::shared_ptr<FrameRecorder> recorder = {},
                  bool use_testnet = false);

    void stop() override;

protected:
    void parseMessage(std::string_view payload) override;
    void onConnected() override;

private:
    void fetchSnapshotAsync();

    std::string symbol_upper_; // e.g. "BTCUSDT", for the REST depth endpoint

    // Testnet uses genuinely different hosts for both the WS stream
    // (passed to ExchangeClient's constructor, not stored here) and the
    // REST snapshot fetch -- stream.testnet.binance.vision vs
    // stream.binance.com, testnet.binance.vision vs api.binance.com.
    // Verified against Binance's testnet docs; see BinanceExecutionClient
    // for the execution-side equivalent.
    bool use_testnet_;

    // Declared last so it is destroyed first; shutdown waits for an
    // in-flight snapshot fetch/retry before the members it touches are
    // destroyed.
    BackgroundTasks background_tasks_;
};

} // namespace hft
