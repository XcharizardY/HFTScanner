#pragma once

#include <functional>
#include <optional>
#include <string>

#include "InventoryManager.hpp"
#include "OrderTypes.hpp"

namespace hft {
using BalanceCallback = std::function<void(std::optional<VenueBalance>)>;

// What ExecutionEngine needs from any exchange's private trading
// connection. BinanceExecutionClient and KrakenExecutionClient implement
// this; ExecutionEngine itself never knows which exchange it's talking
// to beyond this interface.
class IExecutionClient {
public:
    virtual ~IExecutionClient() = default;

    // Fires a market order. Non-blocking / fire-and-forget from the
    // caller's perspective: the actual result (ack, fill, reject)
    // arrives asynchronously as an OrderEvent on the queue passed to
    // ExecutionEngine, not as this call's return value.
    //
    // Returns false only if the request couldn't even be dispatched
    // (e.g. not connected/authenticated yet) -- callers should treat
    // that identically to an immediate Rejected OrderEvent for legging
    // purposes, since either way no order is live on the exchange.
    virtual bool placeMarketOrder(const std::string& client_order_id,
                                   const std::string& symbol,
                                   OrderSide side,
                                   double quantity) = 0;

    // Reconciliation fallback for a leg stuck past ExecutionEngine's
    // attempt timeout: query the exchange directly (REST, not the private
    // WS -- this is specifically for the case where the WS ack/fill was
    // dropped) for this order's true current status, and push the result
    // as a normal OrderEvent onto the same queue placeMarketOrder's
    // results arrive on. Fire-and-forget from the caller's perspective,
    // same as placeMarketOrder. Runs on a dedicated background thread,
    // never blocking the caller or this client's own io_context.
    virtual void queryOrderStatusAsync(const std::string& client_order_id,
                                        const std::string& symbol) = 0;

    // Reconciles currently available account inventory for a base/quote asset pair.
    // Results return on a background thread; nullopt means the poll failed.
    virtual void queryBalancesAsync(const std::string& base_asset,
                                    const std::string& quote_asset,
                                    BalanceCallback callback) = 0;
};

} // namespace hft
