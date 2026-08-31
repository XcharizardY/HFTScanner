#pragma once

#include <optional>
#include <string_view>

#include "TradingRules.hpp"

namespace hft {

// Public metadata requests performed before live execution is allowed. A
// failure returns nullopt; callers must retain fail-closed/conservative rules
// instead of inventing precision from observed book prices.
std::optional<TradingRules> fetchBinanceTradingRules(std::string_view symbol);
std::optional<TradingRules> fetchKrakenTradingRules(std::string_view pair);

} // namespace hft
