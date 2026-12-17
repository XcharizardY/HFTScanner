#include "ArbitrageEngine.hpp"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <array>
#include <thread>

namespace hft {

ArbitrageEngine::ArbitrageEngine(moodycamel::ConcurrentQueue<MarketEvent>& queue,
                                  std::function<void()> on_binance_resync,
                                  std::function<void()> on_kraken_resync,
                                  double min_spread_bps, Config config)
    : queue_(queue),
      on_binance_resync_(std::move(on_binance_resync)),
      on_kraken_resync_(std::move(on_kraken_resync)),
      min_spread_bps_(min_spread_bps),
      config_(std::move(config)) {}

void ArbitrageEngine::run() {
    // Bulk-dequeue amortizes the synchronization cost of the lock-free
    // queue across many events instead of paying it one at a time.
    constexpr size_t kBatchSize = 64;
    std::array<MarketEvent, kBatchSize> batch;

    while (running_) {
        const size_t n = queue_.try_dequeue_bulk(batch.begin(), kBatchSize);
        if (n != 0) {
            for (size_t i = 0; i < n; ++i) {
                handleEvent(batch[i]);
            }
            checkResyncs();
            checkArbitrage();
        } else {
            // Still act on externally flagged resyncs even when the feed
            // is quiet.
            checkResyncs();
        }

        // Execution housekeeping must run on every loop tick, not only
        // when a market-data batch arrived: a dropped ack/fill or a dead
        // feed otherwise leaves order events unread and leg timeouts
        // unfired exactly when they matter most.
        if (execution_engine_) {
            execution_engine_->pollEvents();
            execution_engine_->checkAttemptTimeouts();
        }

        if (n == 0) {
            if (config_.busy_spin) cpuRelax();
            else std::this_thread::yield();
        }
    }
}

void ArbitrageEngine::handleEvent(const MarketEvent& ev) {
    latest_timing_ = ev.timing;
    latest_timing_.dequeued_cycles = readCycleCounter();
    OrderBook& book = (ev.exchange == ExchangeId::Binance) ? binance_book_ : kraken_book_;

    if (ev.type == EventType::Snapshot) {
        if (ev.snapshot && !book.applySnapshot(*ev.snapshot)) {
            // applySnapshot() already flags needsResync() internally on
            // failure; nothing else to do here except let checkResyncs()
            // pick it up this loop iteration.
            return;
        }
        validateChecksumIfPresent(ev, book);
        return;
    }

    // Delta
    if (ev.side == Side::Bid) {
        book.applyDelta(Side::Bid, ev.price, ev.size, ev.first_update_id, ev.final_update_id);
    } else {
        book.applyDelta(Side::Ask, ev.price, ev.size, ev.first_update_id, ev.final_update_id);
    }
    // Only meaningful once the book is Synced -- applyDelta() no-ops the
    // buffering path, and validateChecksumIfPresent() below only runs
    // once book.isSynced(), so a checksum flagged on an event that's
    // still buffering is correctly skipped until it's actually applied.
    validateChecksumIfPresent(ev, book);
}

void ArbitrageEngine::validateChecksumIfPresent(const MarketEvent& ev, OrderBook& book) {
    if (!ev.has_checksum || !book.isSynced()) return;

    // Only Kraken events ever carry a checksum (has_checksum is never set
    // by BinanceClient), so config_.kraken_rules' live-fetched precision
    // is always the right source here regardless of which book this is --
    // see TradingRules::price_decimals/qty_decimals for why these must
    // come from Kraken's AssetPairs response rather than a hardcoded
    // constant once more than one pair is in play.
    auto actual = book.computeChecksum(config_.kraken_rules.price_decimals,
                                        config_.kraken_rules.qty_decimals);
    if (!actual) return; // book doesn't have 10 levels on both sides yet

    if (*actual != ev.expected_checksum) {
        spdlog::warn("[{}] checksum mismatch: expected={} computed={} -- flagging resync",
                     book.symbol(), ev.expected_checksum, *actual);
        book.flagResyncNeeded();
    }
}

void ArbitrageEngine::checkResyncs() {
    if (binance_book_.needsResync()) {
        spdlog::warn("binance book needs resync -- forcing reconnect");
        if (on_binance_resync_) on_binance_resync_();
        binance_book_.reset();
    }
    if (kraken_book_.needsResync()) {
        spdlog::warn("kraken book needs resync -- forcing reconnect");
        if (on_kraken_resync_) on_kraken_resync_();
        kraken_book_.reset();
    }
}

void ArbitrageEngine::checkArbitrage() {
    if (!binance_book_.isSynced() || !kraken_book_.isSynced()) return;

    evaluateDirection("buy Binance / sell Kraken", ExchangeId::Binance, binance_book_,
                      config_.binance_fees, config_.binance_rules, ExchangeId::Kraken,
                      kraken_book_, config_.kraken_fees, config_.kraken_rules);
    evaluateDirection("buy Kraken / sell Binance", ExchangeId::Kraken, kraken_book_,
                      config_.kraken_fees, config_.kraken_rules, ExchangeId::Binance,
                      binance_book_, config_.binance_fees, config_.binance_rules);
}

void ArbitrageEngine::evaluateDirection(const char* label, ExchangeId buy_exchange,
                                        OrderBook& buy_book, const ExchangeFeeSchedule& buy_fee,
                                        const TradingRules& buy_rules, ExchangeId sell_exchange,
                                        OrderBook& sell_book,
                                        const ExchangeFeeSchedule& sell_fee,
                                        const TradingRules& sell_rules) {
    const auto buy_best = buy_book.bestAsk();
    const auto sell_best = sell_book.bestBid();
    if (!buy_best || !sell_best || sell_best->price <= buy_best->price) return;

    // First cap sizing by available retained depth, then conform it to both
    // exchanges' lot steps before doing the VWAP calculation. This prevents
    // a visually attractive quote from becoming an invalid order or an
    // unprofitable sweep once deeper levels are consumed.
    const double requested = std::min({config_.max_trade_quantity,
                                       buy_book.availableQuantity(Side::Ask),
                                       sell_book.availableQuantity(Side::Bid)});
    const double quantity = commonExecutableQuantity(requested, buy_rules, sell_rules);
    if (!satisfiesTradingRules(buy_best->price, quantity, buy_rules) ||
        !satisfiesTradingRules(sell_best->price, quantity, sell_rules)) {
        return;
    }
    const auto buy_vwap = buy_book.vwap(Side::Ask, quantity);
    const auto sell_vwap = sell_book.vwap(Side::Bid, quantity);
    if (!buy_vwap || !sell_vwap) return;

    const double fees = buy_vwap->notional * buy_fee.taker_fee_bps / 10'000.0 +
                        sell_vwap->notional * sell_fee.taker_fee_bps / 10'000.0;
    const double slippage_buffer = buy_vwap->notional * config_.slippage_buffer_bps / 10'000.0;
    const double net_pnl = sell_vwap->notional - buy_vwap->notional - fees - slippage_buffer;
    const double net_bps = net_pnl / buy_vwap->notional * 10'000.0;
    if (net_bps < min_spread_bps_) return;

    latest_timing_.decision_cycles = readCycleCounter();
    latency_.record(latest_timing_);
    spdlog::warn("ARB [{}] buy_vwap={:.2f} sell_vwap={:.2f} net={:.2f}USD ({:.1f}bps) "
                 "qty={:.8f} fee={:.2f} buffer={:.2f}",
                 label, buy_vwap->average_price, sell_vwap->average_price, net_pnl, net_bps,
                 quantity, fees, slippage_buffer);
    if (execution_engine_) {
        execution_engine_->tryExecuteArbitrage(buy_exchange, buy_book.symbol(), sell_exchange,
                                                sell_book.symbol(), buy_vwap->average_price,
                                                sell_vwap->average_price, quantity);
    }
}

} // namespace hft
