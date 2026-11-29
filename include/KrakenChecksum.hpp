#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace hft::kraken {

// Standard CRC-32 (IEEE 802.3 / zlib polynomial 0xEDB88320), which is what
// Kraken's docs mean by "a CRC32 checksum function" -- this is the same
// algorithm used by zlib, Ethernet, PNG, etc. Self-contained (no zlib
// dependency) since this is the only place we need it.
uint32_t crc32(std::string_view data);

// One price level, formatted per Kraken's checksum spec:
//   1. Remove '.' from price and qty
//   2. Remove leading zeros from each
//   3. Concatenate as price + qty
//
// price_str/qty_str must be the exact decimal strings as Kraken would
// serialize them (fixed precision, e.g. "45283.5" / "0.10000000") --
// trailing zeros matter and must be preserved. See formatFixed() below for
// producing that string from a double given the pair's known precision.
std::string formatLevelForChecksum(std::string_view price_str, std::string_view qty_str);

// Formats a double as a fixed-decimal-places string, e.g.
// formatFixed(45283.5, 1) -> "45283.5", formatFixed(0.1, 8) -> "0.10000000".
// This only reproduces Kraken's exact wire formatting if `decimals` matches
// the pair's actual precision as configured on Kraken's side. Callers get
// those values from TradingRulesLoader's AssetPairs fetch (with the
// documented BTC/USD fallback in KrakenClient.hpp); don't hardcode a new
// per-pair precision here.
std::string formatFixed(double value, int decimals);

// asks must be sorted low->high, bids high->low, each already truncated to
// (at most) the top 10 levels -- per Kraken's spec, the checksum only ever
// covers the top 10 regardless of subscription depth.
uint32_t computeBookChecksum(const std::vector<std::pair<double, double>>& asks_low_to_high,
                              const std::vector<std::pair<double, double>>& bids_high_to_low,
                              int price_decimals, int qty_decimals);

} // namespace hft::kraken
