#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include "Latency.hpp"

namespace hft {

enum class ExchangeId : uint8_t { Binance, Kraken };
enum class Side : uint8_t { Bid, Ask };
enum class EventType : uint8_t { Delta, Snapshot };

struct BookLevel {
    double price;
    double size;
};

// Full depth snapshot, delivered once per (re)connect. Heap-allocated via
// shared_ptr deliberately -- this is not a steady-state, hot-path object,
// so paying one allocation per connect/reconnect is a non-issue.
struct SnapshotData {
    std::vector<BookLevel> bids;
    std::vector<BookLevel> asks;
    uint64_t last_update_id = 0; // exchange's sequence number as of this snapshot
};

// The payload passed from a network (I/O) thread into the lock-free queue
// consumed by the strategy thread.
//
// Delta events are the steady-state case and avoid heap allocation so they
// move through moodycamel::ConcurrentQueue cheaply. (MarketEvent as a whole
// is not literally trivially copyable because of the snapshot shared_ptr,
// but the Delta path never populates that pointer.) Snapshot events are
// rare (once per connect) and carry a shared_ptr<SnapshotData> instead.
//
// first_update_id / final_update_id map to Binance's U / u. For Kraken,
// which has no equivalent pair, both fields are set to the same locally
// incremented counter -- see KrakenClient for why that's still a valid
// "only apply if newer" guard.
struct MarketEvent {
    // Producers always overwrite this; value-init avoids indeterminate
    // reads if a future construction path forgets.
    ExchangeId exchange = ExchangeId::Binance;
    EventType type = EventType::Delta;

    // Valid when type == Delta.
    Side side{};
    double price = 0.0;
    double size = 0.0; // 0.0 => remove this price level

    uint64_t first_update_id = 0;
    uint64_t final_update_id = 0;

    // Kraken (both snapshot and update messages) ships a CRC32 of the
    // current top-10 book alongside the data. Set has_checksum on the
    // LAST event of a given exchange message so the strategy thread
    // knows all of that message's levels have already been applied
    // before validating -- see KrakenClient::parseMessage.
    bool has_checksum = false;
    uint32_t expected_checksum = 0;

    // Valid when type == Snapshot.
    std::shared_ptr<SnapshotData> snapshot;

    // Monotonic cycle-counter samples used for relative pipeline profiling.
    // They are filled by the network producer and completed by the strategy
    // thread; no wall-clock assumption is made.
    PipelineTimestamps timing;
};

} // namespace hft
