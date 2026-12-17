cmake_minimum_required(VERSION 3.20)
project(HFTScanner CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

include(CheckIPOSupported)
check_ipo_supported(RESULT HFT_IPO_SUPPORTED OUTPUT HFT_IPO_ERROR)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# ---------------------------------------------------------------------------
# Dependencies
# ---------------------------------------------------------------------------
include(FetchContent)

# Boost.Beast / Boost.Asio -- expected via vcpkg (see README). Boost itself is
# too large to FetchContent sanely; install it with:
#   vcpkg install boost-beast boost-asio openssl
find_package(Boost REQUIRED COMPONENTS system)
find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# simdjson - fast SIMD JSON parsing for order book deltas
FetchContent_Declare(
    simdjson
    URL https://github.com/simdjson/simdjson/archive/refs/tags/v3.10.1.zip
)
FetchContent_MakeAvailable(simdjson)

# moodycamel::ConcurrentQueue - lock-free SPSC/MPMC queue for
# network-thread -> strategy-thread handoff
FetchContent_Declare(
    concurrentqueue
    GIT_REPOSITORY https://github.com/cameron314/concurrentqueue.git
    GIT_TAG v1.0.4
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(concurrentqueue)

# spdlog - async, low-allocation logging
FetchContent_Declare(
    spdlog
    GIT_REPOSITORY https://github.com/gabime/spdlog.git
    GIT_TAG v1.14.1
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(spdlog)

# ---------------------------------------------------------------------------
# Target
# ---------------------------------------------------------------------------
add_executable(hft_scanner
    src/main.cpp
    src/OrderBook.cpp
    src/ExchangeClient.cpp
    src/BinanceClient.cpp
    src/KrakenClient.cpp
    src/MarketReplay.cpp
    src/TradingRulesLoader.cpp
    src/InventoryManager.cpp
    src/AccountReconciler.cpp
    src/KrakenChecksum.cpp
    src/ArbitrageEngine.cpp
    src/OrderTypes.cpp
    src/RiskManager.cpp
    src/Signing.cpp
    src/ExecutionEngine.cpp
    src/BinanceExecutionClient.cpp
    src/BinanceOrderParsing.cpp
    src/KrakenExecutionClient.cpp
    src/KrakenOrderParsing.cpp
)

target_include_directories(hft_scanner PRIVATE include)

# Boost.Asio needs a recent Windows SDK target to use the modern
# condition-variable/IOCP paths; without this it warns and falls back.
if(WIN32)
    target_compile_definitions(hft_scanner PRIVATE _WIN32_WINNT=0x0601)
endif()

target_link_libraries(hft_scanner PRIVATE
    Boost::system
    OpenSSL::SSL
    OpenSSL::Crypto
    Threads::Threads
    simdjson
    concurrentqueue
    spdlog::spdlog
)

if(HFT_IPO_SUPPORTED)
    set_property(TARGET hft_scanner PROPERTY INTERPROCEDURAL_OPTIMIZATION_RELEASE TRUE)
endif()

# ---------------------------------------------------------------------------
# Compiler flags: HFT code cares about this section as much as the logic
# ---------------------------------------------------------------------------
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(hft_scanner PRIVATE
        -O3
        -march=native
        -Wall
        -Wextra
    )
elseif(MSVC)
    target_compile_options(hft_scanner PRIVATE /O2 /W4 /arch:AVX2)
endif()

# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------
enable_testing()

add_executable(kraken_checksum_test
    tests/kraken_checksum_test.cpp
    src/KrakenChecksum.cpp
)
target_include_directories(kraken_checksum_test PRIVATE include)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(kraken_checksum_test PRIVATE -O2 -Wall -Wextra)
endif()

add_test(NAME kraken_checksum_test COMMAND kraken_checksum_test)

add_executable(risk_manager_test
    tests/risk_manager_test.cpp
    src/RiskManager.cpp
)
target_include_directories(risk_manager_test PRIVATE include)
target_link_libraries(risk_manager_test PRIVATE spdlog::spdlog)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(risk_manager_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME risk_manager_test COMMAND risk_manager_test)

add_executable(signing_test
    tests/signing_test.cpp
    src/Signing.cpp
)
target_include_directories(signing_test PRIVATE include)
target_link_libraries(signing_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(signing_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME signing_test COMMAND signing_test)

add_executable(order_book_test
    tests/order_book_test.cpp
    src/OrderBook.cpp
    src/KrakenChecksum.cpp
)
target_include_directories(order_book_test PRIVATE include)
target_link_libraries(order_book_test PRIVATE spdlog::spdlog)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(order_book_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME order_book_test COMMAND order_book_test)

add_executable(trading_rules_test tests/trading_rules_test.cpp)
target_include_directories(trading_rules_test PRIVATE include)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(trading_rules_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME trading_rules_test COMMAND trading_rules_test)

add_executable(market_replay_test
    tests/market_replay_test.cpp
    src/MarketReplay.cpp
)
target_include_directories(market_replay_test PRIVATE include)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(market_replay_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME market_replay_test COMMAND market_replay_test)

add_executable(inventory_manager_test
    tests/inventory_manager_test.cpp
    src/InventoryManager.cpp
)
target_include_directories(inventory_manager_test PRIVATE include)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(inventory_manager_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME inventory_manager_test COMMAND inventory_manager_test)

add_executable(binance_order_parsing_test
    tests/binance_order_parsing_test.cpp
    src/BinanceOrderParsing.cpp
)
target_include_directories(binance_order_parsing_test PRIVATE include)
target_link_libraries(binance_order_parsing_test PRIVATE simdjson)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(binance_order_parsing_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME binance_order_parsing_test COMMAND binance_order_parsing_test)

add_executable(kraken_order_parsing_test
    tests/kraken_order_parsing_test.cpp
    src/KrakenOrderParsing.cpp
)
target_include_directories(kraken_order_parsing_test PRIVATE include)
target_link_libraries(kraken_order_parsing_test PRIVATE simdjson)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(kraken_order_parsing_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME kraken_order_parsing_test COMMAND kraken_order_parsing_test)

add_executable(execution_engine_test
    tests/execution_engine_test.cpp
    src/ExecutionEngine.cpp
    src/RiskManager.cpp
    src/OrderTypes.cpp
    src/InventoryManager.cpp
)
target_include_directories(execution_engine_test PRIVATE include)
target_link_libraries(execution_engine_test PRIVATE spdlog::spdlog concurrentqueue)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(execution_engine_test PRIVATE -O2 -Wall -Wextra)
endif()
add_test(NAME execution_engine_test COMMAND execution_engine_test)
