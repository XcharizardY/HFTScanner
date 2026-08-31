#include "AccountReconciler.hpp"

#include <spdlog/spdlog.h>

#include <utility>

namespace hft {

AccountReconciler::AccountReconciler(IExecutionClient& binance, IExecutionClient& kraken,
                                     std::shared_ptr<InventoryManager> inventory,
                                     std::string base_asset,
                                     std::string binance_quote_asset,
                                     std::string kraken_quote_asset)
    : binance_(binance), kraken_(kraken), inventory_(std::move(inventory)),
      base_asset_(std::move(base_asset)),
      binance_quote_asset_(std::move(binance_quote_asset)),
      kraken_quote_asset_(std::move(kraken_quote_asset)) {}

AccountReconciler::~AccountReconciler() { stop(); }

void AccountReconciler::start() {
    if (running_.exchange(true)) return;
    thread_ = std::thread([this] { run(); });
}

void AccountReconciler::stop() {
    running_ = false;
    if (thread_.joinable()) thread_.join();
}

void AccountReconciler::pollNow() {
    const auto inventory = inventory_;
    binance_.queryBalancesAsync(base_asset_, binance_quote_asset_, [inventory](auto result) {
        if (result) inventory->update(ExchangeId::Binance, *result);
        else spdlog::error("[inventory] Binance account reconciliation failed");
    });
    kraken_.queryBalancesAsync(base_asset_, kraken_quote_asset_, [inventory](auto result) {
        if (result) inventory->update(ExchangeId::Kraken, *result);
        else spdlog::error("[inventory] Kraken account reconciliation failed");
    });
}

void AccountReconciler::run() {
    while (running_) {
        pollNow();
        // Check the stop flag frequently so application shutdown does not
        // wait for a whole 30-second reconciliation interval.
        for (int i = 0; i < 120 && running_; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }
    }
}

} // namespace hft
