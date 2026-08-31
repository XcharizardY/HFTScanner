#pragma once

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

#include "IExecutionClient.hpp"
#include "InventoryManager.hpp"

namespace hft {

class AccountReconciler {
public:
    AccountReconciler(IExecutionClient& binance, IExecutionClient& kraken,
                      std::shared_ptr<InventoryManager> inventory, std::string base_asset = "BTC",
                      std::string binance_quote_asset = "USDT",
                      std::string kraken_quote_asset = "USD");
    ~AccountReconciler();

    void start();
    void stop();
    void pollNow();

private:
    void run();

    IExecutionClient& binance_;
    IExecutionClient& kraken_;
    std::shared_ptr<InventoryManager> inventory_;
    std::string base_asset_;
    std::string binance_quote_asset_;
    std::string kraken_quote_asset_;
    std::atomic<bool> running_{false};
    std::thread thread_;
};

} // namespace hft
