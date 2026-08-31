#pragma once

#include <algorithm>
#include <cmath>

namespace hft {

struct ExchangeFeeSchedule {
    // Basis points deducted from gross proceeds for a taker order.
    double taker_fee_bps = 0.0;
};

struct TradingRules {
    double price_tick = 0.0;
    double quantity_step = 0.0;
    double min_quantity = 0.0;
    double min_notional = 0.0;

    // Decimal precision for price/quantity, as the exchange itself
    // defines it -- needed verbatim (not derived from price_tick/
    // quantity_step via log10, which is fragile against floating-point
    // representation) for Kraken's checksum, which requires exact
    // trailing-zero-padded wire-format strings. Defaults here (1, 8)
    // mirror BTC/USD's known-correct values as a same fallback for this
    // scaffold's single hardcoded pair; fetchKrakenTradingRules()
    // overwrites them with the live values from Kraken's AssetPairs
    // endpoint (pair_decimals/lot_decimals) at startup. Scaling this
    // engine to additional pairs means these MUST come from that live
    // fetch, not this default -- a wrong value here produces a
    // wrong-but-plausible-looking checksum for any pair other than the
    // one these defaults were measured against.
    int price_decimals = 1;
    int qty_decimals = 8;

    bool isConfigured() const noexcept { return quantity_step > 0.0; }
};

inline double truncateToStep(double quantity, double step_size) noexcept {
    if (step_size <= 0.0 || quantity <= 0.0) return 0.0;
    // A tiny epsilon stops representational noise (e.g. 0.3/0.1) from
    // incorrectly rounding an otherwise exact exchange-valid quantity down.
    return std::floor(quantity / step_size + 1e-12) * step_size;
}

inline bool satisfiesTradingRules(double price, double quantity,
                                  const TradingRules& rules) noexcept {
    if (!rules.isConfigured() || quantity < rules.min_quantity) return false;
    return price * quantity + 1e-12 >= rules.min_notional;
}

inline double commonExecutableQuantity(double requested, const TradingRules& first,
                                       const TradingRules& second) noexcept {
    double quantity = requested;
    quantity = truncateToStep(quantity, first.quantity_step);
    quantity = truncateToStep(quantity, second.quantity_step);
    return quantity;
}

} // namespace hft
