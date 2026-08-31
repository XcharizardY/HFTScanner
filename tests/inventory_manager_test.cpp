#include "InventoryManager.hpp"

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
    hft::InventoryManager inventory(0.15);
    std::string reason;
    check(!inventory.approve(hft::ExchangeId::Binance, hft::ExchangeId::Kraken, 0.1, 100.0,
                             &reason) && reason.find("not ready") != std::string::npos,
          "inventory fails closed before reconciliation");

    inventory.update(hft::ExchangeId::Binance, {1.0, 1'000.0});
    inventory.update(hft::ExchangeId::Kraken, {1.0, 1'000.0});
    check(inventory.ready(), "inventory becomes ready once both venues reconcile");
    check(inventory.approve(hft::ExchangeId::Binance, hft::ExchangeId::Kraken, 0.1, 100.0),
          "hedged order inside balance floors is allowed");
    check(!inventory.approve(hft::ExchangeId::Binance, hft::ExchangeId::Kraken, 0.1, 900.0,
                             &reason) && reason.find("safety floor") != std::string::npos,
          "quote floor blocks capital divergence");
    check(!inventory.approve(hft::ExchangeId::Binance, hft::ExchangeId::Kraken, 0.9, 100.0,
                             &reason) && reason.find("safety floor") != std::string::npos,
          "base floor blocks capital divergence");
    return failures == 0 ? 0 : 1;
}
