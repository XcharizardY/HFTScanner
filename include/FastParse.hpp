#pragma once

#include <charconv>
#include <string_view>

namespace hft {

// Parses a decimal price/quantity string_view straight from simdjson with
// no heap allocation (no std::string round-trip, no std::stod). Requires
// std::from_chars<double> support -- MSVC has this fully, GCC needs 11+,
// Clang needs 14+ with libstdc++ 11+ underneath.
//
// Falls through to 0.0 on parse failure; callers in the hot path are
// expected to trust well-formed exchange JSON, but this avoids UB on a
// malformed frame rather than reading garbage.
inline double parseDouble(std::string_view sv) {
    double value = 0.0;
    auto result = std::from_chars(sv.data(), sv.data() + sv.size(), value);
    if (result.ec != std::errc{}) {
        return 0.0;
    }
    return value;
}

} // namespace hft
