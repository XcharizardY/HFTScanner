#include <spdlog/spdlog.h>

#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <csignal>
#include <memory>
#include <thread>

#include "ArbitrageEngine.hpp"
#include "AccountReconciler.hpp"
#include "BinanceClient.hpp"
#include "BinanceExecutionClient.hpp"
#include "ExecutionEngine.hpp"
#include "InventoryManager.hpp"
#include "KrakenClient.hpp"
#include "KrakenExecutionClient.hpp"
#include "MarketEvent.hpp"
#include "MarketReplay.hpp"
#include "OrderEvent.hpp"
#include "RiskManager.hpp"
#include "ThreadTuning.hpp"
#include "TradingRulesLoader.hpp"

namespace {
alignas(64) std::atomic<bool> g_shutdown{false};
void handleSigint(int) { g_shutdown = true; }

// Reads an environment variable; returns empty string if unset. Never
// logs the value -- these are used for API secrets.
std::string getEnv(const char* name) {
#if defined(_MSC_VER)
    // std::getenv is flagged as unsafe by MSVC (C4996); _dupenv_s returns a
    // heap copy we own and must free.
    char* buffer = nullptr;
    size_t size = 0;
    if (_dupenv_s(&buffer, &size, name) != 0 || buffer == nullptr) return {};
    std::string value(buffer);
    std::free(buffer);
    return value;
#else
    const char* v = std::getenv(name);
    return v ? std::string(v) : std::string();
#endif
}

bool isEnabled(const char* name) { return getEnv(name) == "1"; }
} // namespace

int main() {
    spdlog::info("hft_scanner starting");
    std::signal(SIGINT, handleSigint);

    moodycamel::ConcurrentQueue<hft::MarketEvent> market_queue(8192);

    std::shared_ptr<hft::FrameRecorder> recorder;
    const std::string capture_path = getEnv("HFT_RECORD_PATH");
    if (!capture_path.empty()) {
        recorder = std::make_shared<hft::FrameRecorder>(capture_path);
        spdlog::info("recording raw market-data frames to {}", capture_path);
    }

    // ------------------------------------------------------------------
    // Testnet mode: HFT_USE_TESTNET=1 points BinanceClient (market data)
    // and BinanceExecutionClient at Binance's Spot Testnet
    // (ws-api.testnet.binance.vision / testnet.binance.vision) instead of
    // production, verified against Binance's testnet docs. Binance's
    // testnet is real and well-documented; Kraken's is not -- Kraken's
    // only sandbox environment (demo-futures.kraken.com) is for Futures,
    // not Spot. There is currently no way to safely testnet-validate the
    // Kraken execution path at all.
    //
    // Given that, testnet mode deliberately does NOT construct
    // KrakenExecutionClient, AccountReconciler, or the full dual-leg
    // ExecutionEngine -- an arbitrage attempt inherently needs both legs,
    // and there's no safe way to exercise the Kraken leg here. Setting
    // HFT_USE_TESTNET=1 with Kraken execution credentials present does
    // NOT make Kraken safe; it just means Kraken's execution client is
    // never constructed in this mode, full stop, regardless of what
    // credentials happen to be in the environment. Kraken's market-data
    // client (public, read-only, no capital at risk) still runs normally
    // either way.
    // ------------------------------------------------------------------
    const bool use_testnet = isEnabled("HFT_USE_TESTNET");
    if (use_testnet) {
        spdlog::warn("HFT_USE_TESTNET=1: Binance market data + execution will use Binance's "
                     "Spot Testnet. Kraken has no equivalent Spot sandbox -- Kraken execution "
                     "is NOT constructed in this mode, regardless of credentials present. Only "
                     "Binance's execution wire protocol can be validated this way.");
    }

    hft::BinanceClient binance("btcusdt@depth", market_queue, recorder, use_testnet);
    hft::KrakenClient kraken("BTC/USD", market_queue, recorder);

    // Thread affinity and busy spinning are opt-in because they reserve CPU
    // capacity. In a dedicated production host set both variables to 1 and
    // reserve enough physical cores for each network/strategy worker.
    const bool pin_threads = isEnabled("HFT_PIN_THREADS");
    const bool busy_spin = isEnabled("HFT_BUSY_SPIN");
    const unsigned cpu_count = std::max(1u, std::thread::hardware_concurrency());
    const auto pin_worker = [=](unsigned preferred_core, const char* name) {
        if (!pin_threads) return;
        const unsigned core = preferred_core % cpu_count;
        if (hft::pinCurrentThread(core)) spdlog::info("pinned {} thread to CPU {}", name, core);
        else spdlog::warn("could not pin {} thread to CPU {}", name, core);
    };

    // ------------------------------------------------------------------
    // Execution is OFF by default. It only turns on if HFT_ENABLE_EXECUTION=1
    // *and* all four API credentials are present as environment
    // variables. This is deliberate: a scaffold like this should never
    // fire real orders by accident just because it happened to find
    // credentials lying around, and it should never require code changes
    // to stay in safe (detection-only) mode -- the default with zero
    // configuration is always safe.
    //
    // Before setting HFT_ENABLE_EXECUTION=1 against a funded account:
    //   1. Run against Binance's Spot Testnet first (HFT_USE_TESTNET=1,
    //      see the banner above) and confirm order.place / GET order /
    //      account round trip correctly end to end -- HFT_TESTNET_PLACE_TEST_ORDER=1
    //      fires one real diagnostic order using testnet's free virtual
    //      funds. There is no equivalent for Kraken: its only sandbox
    //      (demo-futures.kraken.com) is Futures-only, not Spot, so the
    //      Kraken execution path cannot be safely pre-validated this way.
    //   2. Validate the Kraken executions-channel schema and the account-
    //      reconciliation calls some other way before relying on either
    //      one with a funded account -- e.g. very small real orders under
    //      tight RiskLimits, watched closely, since no sandbox exists.
    //   3. Start with RiskLimits deliberately tiny (see below) and only
    //      raise them once you've watched it behave correctly.
    // ------------------------------------------------------------------
    bool execution_requested = getEnv("HFT_ENABLE_EXECUTION") == "1";

    std::string binance_key = getEnv("BINANCE_API_KEY");
    std::string binance_secret = getEnv("BINANCE_API_SECRET");
    std::string kraken_key = getEnv("KRAKEN_API_KEY");
    std::string kraken_secret = getEnv("KRAKEN_API_SECRET");

    bool have_credentials = !binance_key.empty() && !binance_secret.empty() &&
                             !kraken_key.empty() && !kraken_secret.empty();

    bool execution_enabled = execution_requested && have_credentials;
    if (use_testnet && execution_enabled) {
        // Full dual-leg execution structurally requires Kraken execution
        // too, which testnet mode refuses to construct (see the banner
        // above) -- so execution_enabled specifically means "the full
        // dual-leg pipeline," and that's never true in testnet mode.
        // binance_exec is still constructed and run standalone below, just
        // not wired into ExecutionEngine/ArbitrageEngine.
        execution_enabled = false;
    }
    if (execution_requested && !have_credentials) {
        spdlog::error("HFT_ENABLE_EXECUTION=1 but one or more of "
                       "BINANCE_API_KEY/BINANCE_API_SECRET/KRAKEN_API_KEY/KRAKEN_API_SECRET "
                       "is not set -- staying in detection-only mode");
    }
    if (execution_enabled) {
        spdlog::warn("EXECUTION IS ENABLED -- this process will place real orders");
    } else if (!use_testnet) {
        spdlog::info("running in detection-only mode (no orders will be placed)");
    }

    // In testnet mode, if Binance credentials are present, run a
    // standalone BinanceExecutionClient pointed at testnet -- connected
    // and authenticated, but not wired to ExecutionEngine, so nothing
    // ever calls placeMarketOrder() on it automatically. This validates
    // the connection/auth path (SNI, WS handshake, HMAC signature
    // construction reaching an accepted connection) safely. See
    // HFT_TESTNET_PLACE_TEST_ORDER below for actually exercising
    // order.place end-to-end using Binance's free virtual testnet funds.
    const bool run_testnet_binance_exec =
        use_testnet && execution_requested && !binance_key.empty() && !binance_secret.empty();
    if (use_testnet && execution_requested && !run_testnet_binance_exec) {
        spdlog::warn("HFT_USE_TESTNET=1 and HFT_ENABLE_EXECUTION=1 but BINANCE_API_KEY/"
                     "BINANCE_API_SECRET are not set -- not starting a testnet execution "
                     "client");
    }

    moodycamel::ConcurrentQueue<hft::OrderEvent> order_event_queue(256);

    // Deliberately tiny defaults -- raise these only after you've watched
    // the system behave correctly at this size. See RiskManager.hpp.
    hft::RiskLimits risk_limits;
    risk_limits.max_open_orders = 2;
    risk_limits.max_notional_exposure_usd = 50.0;
    risk_limits.order_rate_per_sec = 1.0;
    risk_limits.order_rate_burst = 2.0;
    risk_limits.max_consecutive_rejects = 3;
    hft::RiskManager risk_manager(risk_limits);

    std::unique_ptr<hft::BinanceExecutionClient> binance_exec;
    std::unique_ptr<hft::KrakenExecutionClient> kraken_exec;
    std::unique_ptr<hft::ExecutionEngine> execution_engine;
    std::shared_ptr<hft::InventoryManager> inventory_manager;
    std::unique_ptr<hft::AccountReconciler> account_reconciler;

    if (execution_enabled) {
        // Full dual-leg pipeline -- never reached when use_testnet is true
        // (execution_enabled is forced false above in that case).
        binance_exec = std::make_unique<hft::BinanceExecutionClient>(binance_key, binance_secret,
                                                                        order_event_queue);
        kraken_exec = std::make_unique<hft::KrakenExecutionClient>(kraken_key, kraken_secret,
                                                                      order_event_queue);
        execution_engine = std::make_unique<hft::ExecutionEngine>(
            *binance_exec, *kraken_exec, risk_manager, order_event_queue);
        inventory_manager = std::make_shared<hft::InventoryManager>(0.15);
        execution_engine->attachInventoryManager(inventory_manager.get());
        account_reconciler = std::make_unique<hft::AccountReconciler>(
            *binance_exec, *kraken_exec, inventory_manager);
        account_reconciler->start();
    } else if (run_testnet_binance_exec) {
        // Standalone testnet diagnostic path -- see the comment above
        // run_testnet_binance_exec's definition. Deliberately not wired
        // into ExecutionEngine.
        binance_exec = std::make_unique<hft::BinanceExecutionClient>(
            binance_key, binance_secret, order_event_queue, /*use_testnet=*/true);
    }

    hft::ArbitrageEngine::Config strategy_config;
    strategy_config.busy_spin = busy_spin;
    if (const auto rules = hft::fetchBinanceTradingRules("BTCUSDT")) {
        strategy_config.binance_rules = *rules;
    } else {
        // A default-constructed TradingRules has quantity_step == 0, which
        // makes commonExecutableQuantity() always floor to 0 and
        // satisfiesTradingRules() always return false -- so the arb check
        // simply never fires for Binance until a live fetch succeeds. This
        // is fail-closed by construction, not a fallback that trades with
        // guessed-at sizing: nothing unsafe happens as a result, spread
        // detection/logging for Kraken is unaffected, but Binance-side
        // opportunities are inert until this resolves (e.g. transient
        // network issue, or exchangeInfo's shape changed -- see
        // TradingRulesLoader.cpp).
        spdlog::warn("failed to fetch live Binance trading rules -- Binance-side arbitrage "
                     "opportunities will not fire (fail-closed) until this succeeds");
    }
    if (const auto rules = hft::fetchKrakenTradingRules("XBTUSD")) {
        strategy_config.kraken_rules = *rules;
    } else {
        spdlog::warn("failed to fetch live Kraken trading rules -- Kraken-side arbitrage "
                     "opportunities will not fire (fail-closed) until this succeeds");
    }
    hft::ArbitrageEngine engine(
        market_queue,
        [&binance] { binance.forceReconnect(); },
        [&kraken] { kraken.forceReconnect(); },
        /*min_spread_bps=*/5.0, strategy_config);

    if (execution_engine) {
        engine.attachExecutionEngine(execution_engine.get());
    }

    // Testnet order.place diagnostic: opt-in, only meaningful alongside
    // HFT_USE_TESTNET=1 + HFT_ENABLE_EXECUTION=1 + Binance credentials.
    // Fires exactly one tiny market BUY on Binance's Spot Testnet using
    // its free virtual funds (no real capital, ever -- run_testnet_binance_exec
    // already guarantees this isn't the production client) so the full
    // signing -> order.place -> response-parsing round trip gets exercised
    // concretely rather than just "the socket connected." The exchange's
    // minimum base quantity alone is not enough for BTCUSDT: Binance also
    // enforces a minimum quote notional. Use a small, step-aligned quantity
    // that clears today's $5 BTCUSDT minimum on the Testnet rather than
    // submitting minQty (which is only about $1 at current prices).
    const bool place_testnet_test_order =
        run_testnet_binance_exec && isEnabled("HFT_TESTNET_PLACE_TEST_ORDER");
    if (isEnabled("HFT_TESTNET_PLACE_TEST_ORDER") && !place_testnet_test_order) {
        spdlog::warn("HFT_TESTNET_PLACE_TEST_ORDER=1 has no effect without HFT_USE_TESTNET=1, "
                     "HFT_ENABLE_EXECUTION=1, and Binance credentials all set");
    }

    std::thread binance_exec_thread, kraken_exec_thread, testnet_drain_thread, test_order_thread;
    if (execution_enabled) {
        binance_exec_thread = std::thread([&] {
            try {
                pin_worker(3, "Binance execution");
                binance_exec->run();
            } catch (const std::exception& e) {
                spdlog::critical("binance execution thread terminated: {}", e.what());
                g_shutdown = true;
            }
        });
        kraken_exec_thread = std::thread([&] {
            try {
                pin_worker(4, "Kraken execution");
                kraken_exec->run();
            } catch (const std::exception& e) {
                spdlog::critical("kraken execution thread terminated: {}", e.what());
                g_shutdown = true;
            }
        });
    } else if (run_testnet_binance_exec) {
        binance_exec_thread = std::thread([&] {
            try {
                pin_worker(3, "Binance execution (testnet)");
                binance_exec->run();
            } catch (const std::exception& e) {
                spdlog::critical("binance testnet execution thread terminated: {}", e.what());
                g_shutdown = true;
            }
        });

        // Nothing else drains order_event_queue in this standalone path
        // (ExecutionEngine, which normally does via pollEvents(), was
        // never constructed here) -- without this, any response to the
        // one-shot test order below would arrive and simply never be
        // observed. Logs every OrderEvent it sees, whatever the source.
        testnet_drain_thread = std::thread([&] {
            hft::OrderEvent ev;
            while (!g_shutdown) {
                if (order_event_queue.try_dequeue(ev)) {
                    spdlog::info("[testnet] OrderEvent: client_order_id={} state={} "
                                 "filled_qty_delta={} fill_price={} reject_reason=\"{}\"",
                                 ev.client_order_id, hft::toString(ev.state), ev.filled_qty_delta,
                                 ev.fill_price, ev.reject_reason);
                } else {
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                }
            }
        });

        if (place_testnet_test_order) {
            test_order_thread = std::thread([&] {
                // Give the WS connection + auth handshake a moment before
                // firing -- placeMarketOrder() would just fail harmlessly
                // if called too early (connected_ still false), but a
                // short wait makes the diagnostic actually useful on the
                // first run instead of requiring a retry.
                std::this_thread::sleep_for(std::chrono::seconds(3));
                if (g_shutdown) return;

                double qty = 0.0;
                if (strategy_config.binance_rules.isConfigured()) {
                    const auto& rules = strategy_config.binance_rules;
                    constexpr double kDiagnosticBtcQuantity = 0.0001;
                    qty = std::max(rules.min_quantity, kDiagnosticBtcQuantity);
                    qty = std::ceil(qty / rules.quantity_step - 1e-12) * rules.quantity_step;
                }
                if (qty <= 0.0) {
                    qty = 0.001;
                    spdlog::warn("[testnet] live Binance trading rules unavailable -- using "
                                 "placeholder test-order quantity {} (unverified against real "
                                 "exchange minimums)",
                                 qty);
                }

                std::string test_id = "testnet-diag-" +
                    std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(
                                        std::chrono::system_clock::now().time_since_epoch())
                                        .count());
                spdlog::warn("[testnet] firing one-shot diagnostic order: BUY {} BTCUSDT "
                             "(client_order_id={})",
                             qty, test_id);
                bool dispatched =
                    binance_exec->placeMarketOrder(test_id, "BTCUSDT", hft::OrderSide::Buy, qty);
                if (!dispatched) {
                    spdlog::error("[testnet] diagnostic order could not be dispatched (client "
                                 "not yet connected?) -- check logs above for connection status");
                }
            });
        }
    }

    std::thread binance_thread([&] {
        try {
            pin_worker(0, "Binance market-data");
            binance.run();
        } catch (const std::exception& e) {
            spdlog::critical("binance market data thread terminated: {}", e.what());
            g_shutdown = true;
        }
    });
    std::thread kraken_thread([&] {
        try {
            pin_worker(1, "Kraken market-data");
            kraken.run();
        } catch (const std::exception& e) {
            spdlog::critical("kraken market data thread terminated: {}", e.what());
            g_shutdown = true;
        }
    });

    // strategy_config, execution engine, and testnet diagnostic wiring
    // all happen above, before this point -- see the block starting at
    // "Testnet order.place diagnostic" for the standalone testnet path.

    // The strategy thread is the one well-defined catch point for
    // hft::RiskKillSwitch: ExecutionEngine::checkAttemptTimeouts() and
    // pollEvents()->onOrderEvent() (via RiskManager::onOrderClosed /
    // adjustExposure) can throw it, and it must never be allowed to
    // propagate to std::terminate(). Catching it here means "stop
    // trading immediately," not "ignore and continue" -- g_shutdown is
    // set and the whole process winds down.
    int exit_code = 0;
    std::thread strategy_thread([&] {
        try {
            pin_worker(2, "strategy");
            engine.run();
        } catch (const hft::RiskKillSwitch& e) {
            spdlog::critical("RISK KILL SWITCH TRIPPED: {} -- shutting down", e.what());
            g_shutdown = true;
            exit_code = 1;
        } catch (const std::exception& e) {
            spdlog::critical("strategy thread terminated: {}", e.what());
            g_shutdown = true;
            exit_code = 1;
        }
    });

    while (!g_shutdown) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    spdlog::info("shutting down");
    binance.stop();
    kraken.stop();
    engine.stop();
    if (execution_enabled) {
        account_reconciler->stop();
        binance_exec->stop();
        kraken_exec->stop();
    } else if (run_testnet_binance_exec) {
        binance_exec->stop();
    }

    binance_thread.join();
    kraken_thread.join();
    strategy_thread.join();
    if (execution_enabled) {
        binance_exec_thread.join();
        kraken_exec_thread.join();
    } else if (run_testnet_binance_exec) {
        binance_exec_thread.join();
        testnet_drain_thread.join(); // loop condition is g_shutdown, already set above
        // Not joined unconditionally: only actually started a thread when
        // place_testnet_test_order was true. joinable() is the correct
        // guard here (an empty/default std::thread is never joinable).
        if (test_order_thread.joinable()) test_order_thread.join();
    }

    if (recorder) {
        recorder->stop();
        spdlog::info("market-data recorder stopped (dropped_frames={})", recorder->droppedFrames());
    }

    return exit_code;
}
