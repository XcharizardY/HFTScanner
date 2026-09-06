#include "OrderBook.hpp"
#include <spdlog/spdlog.h>
#include <algorithm>
#include <cmath>
#include "KrakenChecksum.hpp"

namespace hft {

void OrderBook::markSnapshotRequested() {
    auto expected = SyncState::Buffering;
    if (!state_.compare_exchange_strong(expected, SyncState::Snapshotting)) {
        state_.store(SyncState::Snapshotting, std::memory_order_relaxed);
    }
}

void OrderBook::applyLevelTo(std::array<BookLevel, kMaxLevels>& levels, size_t& count,
                             bool descending, double price, double size) {
    const auto begin = levels.begin();
    const auto end = begin + static_cast<std::ptrdiff_t>(count);

    const auto pos_it = std::lower_bound(begin, end, price,
        [descending](const BookLevel& level, double target) {
            return descending ? level.price > target : level.price < target;
        });

    const size_t pos = static_cast<size_t>(pos_it - begin);
    const bool exists = pos < count && levels[pos].price == price;

    if (size <= 0.0) {
        if (!exists) return;
        std::move(begin + static_cast<std::ptrdiff_t>(pos + 1), end,
                  begin + static_cast<std::ptrdiff_t>(pos));
        --count;
        return;
    }

    if (exists) {
        levels[pos].size = size;
        return;
    }

    if (count == kMaxLevels && pos == count) return;

    const size_t new_count = std::min(count + 1, kMaxLevels);
    if (pos + 1 < new_count) {
        std::move_backward(begin + static_cast<std::ptrdiff_t>(pos),
                           begin + static_cast<std::ptrdiff_t>(new_count - 1),
                           begin + static_cast<std::ptrdiff_t>(new_count));
    }

    levels[pos] = BookLevel{price, size};
    count = new_count;
}

void OrderBook::applyLevel(Side side, double price, double size) {
    if (side == Side::Bid) {
        applyLevelTo(bids_, bid_count_, true, price, size);
    } else {
        applyLevelTo(asks_, ask_count_, false, price, size);
    }
}

void OrderBook::applyDelta(Side side, double price, double size,
                           uint64_t first_update_id, uint64_t final_update_id) {
    SyncState s = state_.load(std::memory_order_relaxed);

    if (s == SyncState::Disconnected) {
        state_.store(SyncState::Buffering, std::memory_order_relaxed);
        s = SyncState::Buffering;
    }

    if (s == SyncState::Buffering || s == SyncState::Snapshotting) {
        if (buffer_.size() >= kMaxBufferedEvents) {
            spdlog::warn("[{}] delta buffer overflow ({} events) before snapshot arrived -- "
                         "aborting sync attempt", symbol_, buffer_.size());
            buffer_.clear();
            needs_resync_.store(true, std::memory_order_relaxed);
            return;
        }
        buffer_.push_back(BufferedDelta{side, price, size, first_update_id, final_update_id});
        return;
    }

    // One exchange delta message may contain many price levels.  The
    // network clients emit one MarketEvent per level, so all of those
    // events carry the same U/u pair.  Validate continuity only when a
    // new message arrives, but apply every level in that message.
    if (final_update_id < last_final_update_id_) {
        return; // Stale message from before the last processed message.
    }

    if (final_update_id > last_final_update_id_) {
        if (first_update_id > last_final_update_id_ + 1) {
            spdlog::warn("[{}] sequence gap detected: expected first_update_id<={}, got {} -- "
                         "flagging for resync", symbol_, last_final_update_id_ + 1, first_update_id);
            needs_resync_.store(true, std::memory_order_relaxed);
            return;
        }
        last_final_update_id_ = final_update_id;
    }

    applyLevel(side, price, size);
}

bool OrderBook::applySnapshot(const SnapshotData& snapshot) {
    if (needs_resync_.load(std::memory_order_relaxed)) return false;

    std::sort(buffer_.begin(), buffer_.end(), [](const BufferedDelta& a, const BufferedDelta& b) {
        return a.final_update_id < b.final_update_id;
    });

    size_t start = 0;
    while (start < buffer_.size() && buffer_[start].final_update_id <= snapshot.last_update_id) {
        ++start;
    }

    if (start < buffer_.size()) {
        const auto& first = buffer_[start];
        if (first.first_update_id > snapshot.last_update_id + 1) {
            spdlog::warn("[{}] snapshot does not bridge buffered deltas (lastUpdateId={}, "
                         "first buffered U={} u={}) -- resync required", symbol_,
                         snapshot.last_update_id, first.first_update_id, first.final_update_id);
            buffer_.clear();
            needs_resync_.store(true, std::memory_order_relaxed);
            return false;
        }
    }

    bid_count_ = 0;
    ask_count_ = 0;
    for (const auto& level : snapshot.bids) applyLevel(Side::Bid, level.price, level.size);
    for (const auto& level : snapshot.asks) applyLevel(Side::Ask, level.price, level.size);

    last_final_update_id_ = snapshot.last_update_id;

    for (size_t i = start; i < buffer_.size(); ++i) {
        const auto& delta = buffer_[i];

        if (delta.final_update_id < last_final_update_id_) continue;

        if (delta.final_update_id > last_final_update_id_) {
            if (delta.first_update_id > last_final_update_id_ + 1) {
                spdlog::warn("[{}] gap in buffered deltas during drain: expected U<={}, got {} "
                             "-- resync required", symbol_, last_final_update_id_ + 1,
                             delta.first_update_id);
                buffer_.clear();
                needs_resync_.store(true, std::memory_order_relaxed);
                return false;
            }
            last_final_update_id_ = delta.final_update_id;
        }

        applyLevel(delta.side, delta.price, delta.size);
    }

    buffer_.clear();
    buffer_.reserve(kMaxBufferedEvents);
    state_.store(SyncState::Synced, std::memory_order_relaxed);

    spdlog::info("[{}] synced (lastUpdateId={}, bids={}, asks={})", symbol_, last_final_update_id_,
                 bid_count_, ask_count_);
    return true;
}

void OrderBook::reset() {
    bid_count_ = 0;
    ask_count_ = 0;
    buffer_.clear();
    buffer_.reserve(kMaxBufferedEvents);
    last_final_update_id_ = 0;
    state_.store(SyncState::Disconnected, std::memory_order_relaxed);
    needs_resync_.store(false, std::memory_order_relaxed);
}

std::optional<uint32_t> OrderBook::computeChecksum(int price_decimals, int qty_decimals) const {
    if (bid_count_ < 10 || ask_count_ < 10) return std::nullopt;

    std::vector<std::pair<double, double>> asks;
    std::vector<std::pair<double, double>> bids;
    asks.reserve(10);
    bids.reserve(10);

    for (size_t i = 0; i < 10; ++i) {
        asks.emplace_back(asks_[i].price, asks_[i].size);
        bids.emplace_back(bids_[i].price, bids_[i].size);
    }

    return kraken::computeBookChecksum(asks, bids, price_decimals, qty_decimals);
}

std::optional<BookLevel> OrderBook::bestBid() const {
    if (bid_count_ == 0) return std::nullopt;
    return bids_[0];
}

std::optional<BookLevel> OrderBook::bestAsk() const {
    if (ask_count_ == 0) return std::nullopt;
    return asks_[0];
}

std::optional<OrderBook::VwapQuote> OrderBook::vwap(Side side, double quantity) const {
    if (quantity <= 0.0) return std::nullopt;
    const auto& levels = side == Side::Bid ? bids_ : asks_;
    const size_t count = side == Side::Bid ? bid_count_ : ask_count_;

    double remaining = quantity;
    double notional = 0.0;

    for (size_t i = 0; i < count && remaining > 0.0; ++i) {
        const double filled = std::min(remaining, levels[i].size);
        notional += filled * levels[i].price;
        remaining -= filled;
    }

    if (remaining > 1e-12) return std::nullopt;
    return VwapQuote{quantity, notional, notional / quantity};
}

double OrderBook::availableQuantity(Side side) const noexcept {
    const auto& levels = side == Side::Bid ? bids_ : asks_;
    const size_t count = side == Side::Bid ? bid_count_ : ask_count_;
    double total = 0.0;
    for (size_t i = 0; i < count; ++i) total += levels[i].size;
    return total;
}

} // namespace hft
