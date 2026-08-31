#include "KrakenChecksum.hpp"

#include <algorithm>
#include <array>
#include <cstdio>

namespace hft::kraken {

namespace {

// Standard reflected CRC-32 table, polynomial 0xEDB88320.
constexpr std::array<uint32_t, 256> makeCrcTable() {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) {
            c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
        }
        table[i] = c;
    }
    return table;
}

constexpr std::array<uint32_t, 256> kCrcTable = makeCrcTable();

} // namespace

uint32_t crc32(std::string_view data) {
    uint32_t crc = 0xFFFFFFFFu;
    for (unsigned char byte : data) {
        crc = kCrcTable[(crc ^ byte) & 0xFFu] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFu;
}

namespace {

// Strips '.' then leading zeros from a decimal string, per Kraken's
// checksum spec. "45283.5" -> "452835". "0.00100000" -> "000100000" ->
// "100000". A value that reduces to all zeros (e.g. "0.0" -> "00" ->
// "") is left as a single "0" -- the docs' worked example never hits
// this case, but leaving an empty string would silently corrupt the
// concatenation, so this is the conservative choice.
std::string stripDecimalAndLeadingZeros(std::string_view s) {
    std::string digits;
    digits.reserve(s.size());
    for (char c : s) {
        if (c != '.') digits.push_back(c);
    }
    size_t first_nonzero = digits.find_first_not_of('0');
    if (first_nonzero == std::string::npos) {
        return "0";
    }
    return digits.substr(first_nonzero);
}

} // namespace

std::string formatLevelForChecksum(std::string_view price_str, std::string_view qty_str) {
    return stripDecimalAndLeadingZeros(price_str) + stripDecimalAndLeadingZeros(qty_str);
}

std::string formatFixed(double value, int decimals) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%.*f", decimals, value);
    return std::string(buf);
}

uint32_t computeBookChecksum(const std::vector<std::pair<double, double>>& asks_low_to_high,
                              const std::vector<std::pair<double, double>>& bids_high_to_low,
                              int price_decimals, int qty_decimals) {
    std::string input;
    input.reserve(320); // ~20 levels * ~16 chars, avoids reallocation

    auto append = [&](const std::vector<std::pair<double, double>>& levels) {
        size_t n = std::min<size_t>(levels.size(), 10);
        for (size_t i = 0; i < n; ++i) {
            std::string price_str = formatFixed(levels[i].first, price_decimals);
            std::string qty_str = formatFixed(levels[i].second, qty_decimals);
            input += formatLevelForChecksum(price_str, qty_str);
        }
    };

    append(asks_low_to_high);
    append(bids_high_to_low);

    return crc32(input);
}

} // namespace hft::kraken
