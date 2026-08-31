#include "TradingRules.hpp"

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
} // namespace

int main() {
    const hft::TradingRules binance{0.01, 0.00001, 0.00001, 10.0};
    const hft::TradingRules kraken{0.1, 0.00000001, 0.00000001, 0.0};

    check(std::abs(hft::truncateToStep(0.001239999999, 0.00001) - 0.00123) < 1e-12,
          "truncateToStep rounds down to exchange step");
    check(hft::satisfiesTradingRules(50'000.0, 0.0002, binance),
          "minimum Binance notional is accepted");
    check(!hft::satisfiesTradingRules(50'000.0, 0.00019999, binance),
          "sub-minimum notional is rejected");
    check(std::abs(hft::commonExecutableQuantity(0.001239999999, binance, kraken) - 0.00123) <
              1e-12,
          "shared quantity conforms to both venue steps");

    return failures == 0 ? 0 : 1;
}
