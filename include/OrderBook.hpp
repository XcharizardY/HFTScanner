#pragma once

#include <atomic>
#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "MarketEvent.hpp"

namespace hft {

enum class SyncState : uint8_t {
    Disconnected, // no data yet / just reset after a desync
    Buffering,    // WS deltas arriving, snapshot not yet requested
    Snapshotting, // snapshot REST request in flight, still buffering deltas
    Synced        // snapshot applied, buffer drained, book is live
};

// Local, exchange-side order book maintained via snapshot + delta sync,
// per the standard exchange pattern:
//
//   1. Start buffering incoming deltas (state: Buffering).
//   2. Fire a REST request for a full depth snapshot (state: Snapshotting).
//   3. On snapshot arrival: drop any buffered delta with
//      final_update_id <= snapshot.last_update_id, validate that the first
//      surviving delta actually bridges the snapshot (see applySnapshot),
//      apply it and everything after, then switch to Synced.
//   4. If validation fails (gap, or buffer overflowed before the snapshot
//      arrived), wipe everything and start over from Disconnected.
//
// All mutation and reads happen from the strategy thread after it pops
// events off the shared queue. This is a deliberate single-threaded
// component: no mutexes and no node-based containers are permitted here.
class OrderBook {
public:
    // Cap on buffered deltas while waiting on the snapshot. If a
    // connection is slow enough that this fills up, we abort the sync
    // attempt rather than let the buffer grow unbounded -- see
    // needsResync().
    static constexpr size_t kMaxBufferedEvents = 5000;
    // Binance's snapshot is requested with depth 1000. Keeping a contiguous
    // 1024-level window preserves that depth while placing the decision
    // critical top levels in cache-friendly storage.
    static constexpr size_t kMaxLevels = 1024;

    explicit OrderBook(std::string symbol) : symbol_(std::move(symbol)) {
        buffer_.reserve(kMaxBufferedEvents);
    }

    // Call once the network client has fired the REST snapshot request,
    // so callers/logs can distinguish "still buffering, haven't asked
    // yet" from "snapshot is in flight." Purely for observability --
    // applyDelta() buffers identically in both Buffering and Snapshotting
    // states, so correctness does not depend on this being called. Not
    // currently wired up by BinanceClient/KrakenClient since, by design,
    // network threads never touch OrderBook directly; hook this up later
    // via a status flag on the client if the extra granularity in logs
    // turns out to matter.
    void markSnapshotRequested();

    // Applies (or buffers, depending on state) a single delta.
    // first_update_id/final_update_id are Binance's U/u; for exchanges
    // without that pair (Kraken), pass the same value for both.
    void applyDelta(Side side, double price, double size,
                     uint64_t first_update_id, uint64_t final_update_id);

    // Loads a full snapshot and drains anything buffered during the wait.
    // Returns false if the buffered deltas don't bridge cleanly to the
    // snapshot (a gap was detected) or the buffer had already overflowed
    // -- callers should treat that as needsResync() and restart the whole
    // connect/snapshot flow.
    bool applySnapshot(const SnapshotData& snapshot);

    // True if the buffer overflowed or a snapshot bridge failed and the
    // caller hasn't reset() yet. Sticky until reset() is called.
    bool needsResync() const { return needs_resync_.load(std::memory_order_relaxed); }

    // External trigger for the same resync path -- used by callers that
    // detect desync some other way (e.g. ArbitrageEngine validating a
    // Kraken checksum against computeChecksum() below).
    void flagResyncNeeded() { needs_resync_.store(true, std::memory_order_relaxed); }

    // Computes the checksum of the current top-10 bids/asks, for
    // exchanges (Kraken) that ship one to validate against. See
    // KrakenChecksum.hpp for the algorithm. Returns std::nullopt if the
    // book doesn't have at least 10 levels on EACH side yet -- Kraken's
    // checksum always reflects their full top-10 on both sides, so
    // checksumming a partially-populated local book (e.g. momentarily
    // right after a fresh sync, before enough levels have arrived) isn't
    // a meaningful desync signal at all: it's comparing a checksum over
    // fewer levels against one computed over exactly 10+10, which is
    // guaranteed to mismatch regardless of whether the book is actually
    // correct. A prior version of this check only required non-empty
    // (count != 0), which could produce exactly that kind of false-positive
    // mismatch immediately after connecting -- see README's checksum notes.
    std::optional<uint32_t> computeChecksum(int price_decimals, int qty_decimals) const;

    // Wipes all state back to Disconnected. Call after needsResync() is
    // observed and the caller has torn down/reconnected the WS client.
    void reset();

    std::optional<BookLevel> bestBid() const;
    std::optional<BookLevel> bestAsk() const;

    struct VwapQuote {
        double quantity = 0.0;
        double notional = 0.0;
        double average_price = 0.0;
    };

    // Walks the requested side from best to worse price and returns no value
    // when the requested quantity cannot be completely filled from retained
    // depth. Used to reject top-of-book mirages before order submission.
    std::optional<VwapQuote> vwap(Side side, double quantity) const;
    double availableQuantity(Side side) const noexcept;

    SyncState state() const { return state_.load(std::memory_order_relaxed); }
    bool isSynced() const { return state() == SyncState::Synced; }
    const std::string& symbol() const { return symbol_; }

private:
    struct BufferedDelta {
        Side side;
        double price;
        double size;
        uint64_t first_update_id;
        uint64_t final_update_id;
    };

    // Applies an update to a price-sorted fixed-capacity array. Updating an
    // existing level is O(levels); unlike std::map it entails no allocation
    // or pointer traversal and its working set is contiguous.
    void applyLevel(Side side, double price, double size);
    static void applyLevelTo(std::array<BookLevel, kMaxLevels>& levels, size_t& count,
                             bool descending, double price, double size);

    std::string symbol_;
    alignas(64) std::array<BookLevel, kMaxLevels> bids_{}; // descending, best first
    alignas(64) std::array<BookLevel, kMaxLevels> asks_{}; // ascending, best first
    size_t bid_count_ = 0;
    size_t ask_count_ = 0;

    uint64_t last_final_update_id_ = 0; // last applied final_update_id, for continuity checks

    std::atomic<SyncState> state_{SyncState::Disconnected};
    std::atomic<bool> needs_resync_{false};

    std::vector<BufferedDelta> buffer_;
};

} // namespace hft
