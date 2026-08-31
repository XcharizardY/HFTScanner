#pragma once

#include <atomic>
#include <concurrentqueue.h>
#include <functional>
#include <utility>

#include "ExecutionEngine.hpp"
#include "Latency.hpp"
#include "MarketEvent.hpp"
#include "OrderBook.hpp"
#include "TradingRules.hpp"

namespace hft {

// Runs on its own thread. Drains MarketEvents pushed by the exchange
// network threads, applies them to the appropriate local OrderBook, and
// checks the cross-exchange spread after every batch.
//
// This is intentionally the "strategy" boundary described in the
// architecture doc: network threads never touch OrderBook state directly,
// and this thread never blocks on I/O.
//
// It's also the sole writer to both OrderBooks, which is what makes the
// U/u and Kraken-checksum continuity checks meaningful -- there's no
// other thread that could interleave a conflicting write.
class ArbitrageEngine {
public:
    struct Config {
        ExchangeFeeSchedule binance_fees{10.0};
        ExchangeFeeSchedule kraken_fees{26.0};
        TradingRules binance_rules{0.01, 0.00001, 0.00001, 10.0};
        // Bootstrap values are replaced from AssetPairs at process startup.
        // They are retained only if the public metadata request is unavailable.
        TradingRules kraken_rules{0.1, 0.00000001, 0.00000001, 0.0};
        double slippage_buffer_bps = 5.0;
        double max_trade_quantity = 0.01;
        bool busy_spin = false;
    };
    // on_binance_resync / on_kraken_resync are called (from this thread)
    // when the corresponding OrderBook flags needsResync() -- wire these
    // to the matching ExchangeClient::forceReconnect() in main.cpp. Kept
    // as std::function rather than a concrete client reference so this
    // class doesn't need to know about ExchangeClient/BinanceClient/
    // KrakenClient at all.
    ArbitrageEngine(moodycamel::ConcurrentQueue<MarketEvent>& queue,
                     std::function<void()> on_binance_resync,
                     std::function<void()> on_kraken_resync,
                     double min_spread_bps = 5.0, Config config = {});

    // Execution is opt-in and off by default: with no ExecutionEngine
    // attached, checkArbitrage() only detects and logs opportunities
    // (the original, safe behavior). Call this explicitly -- and only
    // after you've validated the sync/checksum machinery and tested
    // against an exchange testnet -- to actually start firing orders.
    void attachExecutionEngine(ExecutionEngine* engine) { execution_engine_ = engine; }
    void setConfig(Config config) { config_ = std::move(config); }
    PipelineLatencySnapshot latencySnapshot() const noexcept { return latency_.snapshot(); }

    // Runs until stop() is called. Intended to be the entry point of a
    // dedicated std::thread.
    void run();

    void stop() { running_ = false; }

    OrderBook& binanceBook() { return binance_book_; }
    OrderBook& krakenBook() { return kraken_book_; }

private:
    void handleEvent(const MarketEvent& ev);
    void validateChecksumIfPresent(const MarketEvent& ev, OrderBook& book);
    void checkResyncs();
    void checkArbitrage();
    void evaluateDirection(const char* label, ExchangeId buy_exchange, OrderBook& buy_book,
                           const ExchangeFeeSchedule& buy_fee, const TradingRules& buy_rules,
                           ExchangeId sell_exchange, OrderBook& sell_book,
                           const ExchangeFeeSchedule& sell_fee, const TradingRules& sell_rules);

    moodycamel::ConcurrentQueue<MarketEvent>& queue_;
    OrderBook binance_book_{"BTCUSDT"};
    OrderBook kraken_book_{"BTC/USD"};

    std::function<void()> on_binance_resync_;
    std::function<void()> on_kraken_resync_;

    double min_spread_bps_; // minimum edge, in basis points, to log/act on
    Config config_;

    // nullptr = detection-only (paper mode). See attachExecutionEngine().
    ExecutionEngine* execution_engine_ = nullptr;

    PipelineTimestamps latest_timing_{};
    PipelineLatencyTracker latency_;

    alignas(64) std::atomic<bool> running_{true};
};

} // namespace hft
