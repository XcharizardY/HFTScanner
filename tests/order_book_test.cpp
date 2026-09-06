#include "OrderBook.hpp"

#include <cmath>
#include <cstdio>

namespace {
int failures = 0;

void check(bool condition, const char* label) {
    if (!condition) {
        std::fprintf(stderr, "FAILED: %s\n", label);
        ++failures;
    } else {
        std::printf("ok: %s\n", label);
    }
}

hft::SnapshotData snapshot() {
    hft::SnapshotData result;
    result.last_update_id = 100;
    result.bids = {{99.0, 1.0}, {98.0, 2.0}, {97.0, 3.0}};
    result.asks = {{101.0, 1.0}, {102.0, 2.0}, {103.0, 3.0}};
    return result;
}

// Exercises OrderBook::applyLevelTo's capacity-limited insert path -- the
// trickiest, least-obviously-correct branch in the fixed-array rewrite,
// and one that fails silently (no crash, no log, just a quietly wrong
// book) rather than loudly. Traced by hand during review; this gives it
// the same "verify against a real assertion, not just inspection" bar
// the rest of this project holds itself to (Kraken checksum, HMAC
// signing, RiskManager).
void testCapacityLimitedInsert() {
    hft::OrderBook book("CAP");

    // Fill to exactly kMaxLevels (1024) bids at prices 1.0..1024.0, size
    // 1.0 each, so every quantity in this test is an easy-to-check whole
    // number and any off-by-one in the eviction math shows up as a wrong
    // total rather than something that could round away unnoticed.
    hft::SnapshotData full;
    full.last_update_id = 1000;
    full.bids.reserve(hft::OrderBook::kMaxLevels);
    for (size_t i = 1; i <= hft::OrderBook::kMaxLevels; ++i) {
        full.bids.push_back({static_cast<double>(i), 1.0});
    }
    full.asks = {{2000.0, 1.0}}; // unrelated to this test; just needs to be non-empty-ish

    check(book.applySnapshot(full), "capacity: full 1024-level snapshot accepted");
    check(book.bestBid() && book.bestBid()->price == 1024.0,
          "capacity: best bid is the highest of the 1024 seeded prices");

    const double full_total = book.availableQuantity(hft::Side::Bid);
    check(std::abs(full_total - 1024.0) < 1e-9,
          "capacity: available quantity across all 1024 levels sums correctly");

    // Insert a NEW level that sorts in the middle (better than the
    // current worst at price=1.0, worse than the best at price=1024.0).
    // The array is already at kMaxLevels, so this must evict the current
    // worst level to make room -- exactly the branch that move_backward's
    // range has to get right.
    book.applyDelta(hft::Side::Bid, 500.5, 99.0, 1001, 1001);

    const double after_insert_total = book.availableQuantity(hft::Side::Bid);
    // Expected: -1.0 for the evicted price=1.0 level, +99.0 for the new
    // one. If eviction dropped the wrong element, or the shift was off by
    // one, this total will be wrong even though nothing crashes.
    check(std::abs(after_insert_total - (full_total - 1.0 + 99.0)) < 1e-9,
          "capacity: inserting a mid-book level while full evicts exactly the prior worst level");

    check(book.bestBid() && book.bestBid()->price == 1024.0,
          "capacity: best bid is untouched by a mid-book insert");

    // The total is now an exact, known quantity (1122.0) -- vwap() should
    // succeed for exactly that much retained depth and fail for even
    // slightly more, which pins down that the array holds precisely the
    // right set of levels, not just a total that happens to match by
    // coincidence of a compensating pair of bugs.
    check(book.vwap(hft::Side::Bid, after_insert_total).has_value(),
          "capacity: vwap succeeds for exactly the retained total");
    check(!book.vwap(hft::Side::Bid, after_insert_total + 0.5),
          "capacity: vwap fails for anything beyond the retained total");

    // Now attempt to insert a level WORSE than everything currently
    // retained (price=0.5, below the new worst of price=2.0 now that
    // price=1.0 was evicted) while still at capacity. Per applyLevelTo's
    // early-return guard, this must be silently dropped -- there's no
    // room, and it can't possibly become the best quote, so evicting a
    // better level to make space for it would be actively wrong.
    book.applyDelta(hft::Side::Bid, 0.5, 50.0, 1002, 1002);

    const double after_worse_insert_total = book.availableQuantity(hft::Side::Bid);
    check(std::abs(after_worse_insert_total - after_insert_total) < 1e-9,
          "capacity: inserting a level worse than everything retained while full is a no-op");
    check(book.bestBid() && book.bestBid()->price == 1024.0,
          "capacity: best bid still untouched after the rejected worse-than-all insert");
}
// Regression test for the fix that changed computeChecksum()'s guard
// from "non-empty" to "at least 10 levels on each side." Before this fix,
// a book with only a handful of levels (e.g. right after a fresh sync,
// before enough depth has arrived) would still attempt to compute a
// checksum -- guaranteed to mismatch Kraken's real one, which always
// reflects their full top-10 on both sides, not a false signal of actual
// desync. This is exactly the kind of bug that would manifest as
// "checksum mismatches immediately after connecting" without there being
// anything actually wrong with the book.
void testChecksumRequiresFullDepth() {
    hft::OrderBook book("DEPTH");

    hft::SnapshotData thin;
    thin.last_update_id = 1;
    thin.bids = {{99.0, 1.0}, {98.0, 1.0}, {97.0, 1.0}};
    thin.asks = {{101.0, 1.0}, {102.0, 1.0}, {103.0, 1.0}};
    check(book.applySnapshot(thin), "depth-guard: thin snapshot (3+3 levels) accepted");

    check(!book.computeChecksum(1, 8),
          "depth-guard: computeChecksum returns nullopt with fewer than 10 levels per side "
          "(previously would have computed a guaranteed-wrong checksum instead)");

    // Fill out to exactly 10 levels on each side.
    for (int i = 0; i < 7; ++i) {
        // Each pair belongs to one multi-level exchange message, so both
        // levels deliberately share the same update ID.
        const uint64_t update_id = 2 + i;
        book.applyDelta(hft::Side::Bid, 96.0 - i, 1.0, update_id, update_id);
        book.applyDelta(hft::Side::Ask, 104.0 + i, 1.0, update_id, update_id);
    }

    check(book.computeChecksum(1, 8).has_value(),
          "depth-guard: computeChecksum returns a value once both sides reach 10 levels");
}

void testSnapshotDrainAppliesEveryLevelFromOneMessage() {
    hft::OrderBook book("DRAIN");

    // Deltas can arrive before the REST snapshot. Both levels below are in
    // one message and must survive the buffered-drain path.
    book.applyDelta(hft::Side::Bid, 100.0, 2.0, 11, 11);
    book.applyDelta(hft::Side::Ask, 101.0, 3.0, 11, 11);

    hft::SnapshotData initial;
    initial.last_update_id = 10;
    initial.bids = {{99.0, 1.0}};
    initial.asks = {{102.0, 1.0}};

    check(book.applySnapshot(initial),
          "snapshot drain accepts a multi-level bridging message");
    check(book.bestBid() && book.bestBid()->price == 100.0,
          "snapshot drain applies the bid level from a multi-level message");
    check(book.bestAsk() && book.bestAsk()->price == 101.0,
          "snapshot drain applies the ask level from a multi-level message");
}
} // namespace

int main() {
    hft::OrderBook book("TEST");
    check(book.applySnapshot(snapshot()), "flat book accepts initial snapshot");
    check(book.bestBid()->price == 99.0 && book.bestAsk()->price == 101.0,
          "best levels are retained in sorted contiguous storage");

    book.applyDelta(hft::Side::Bid, 100.0, 0.5, 101, 101);
    book.applyDelta(hft::Side::Ask, 100.5, 0.25, 102, 102);
    check(book.bestBid()->price == 100.0 && book.bestAsk()->price == 100.5,
          "better incremental levels move to the front");

    const auto ask_vwap = book.vwap(hft::Side::Ask, 1.25);
    check(ask_vwap && std::abs(ask_vwap->average_price - 100.9) < 1e-9,
          "VWAP consumes multiple ask levels");
    check(!book.vwap(hft::Side::Bid, 100.0), "VWAP rejects quantity beyond retained depth");

    book.applyDelta(hft::Side::Bid, 100.0, 0.0, 103, 103);
    check(book.bestBid()->price == 99.0, "level deletion restores next-best bid");

    testCapacityLimitedInsert();
    testChecksumRequiresFullDepth();
    testSnapshotDrainAppliesEveryLevelFromOneMessage();

    return failures == 0 ? 0 : 1;
}
