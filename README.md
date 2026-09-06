# [HFT]Scanner

Real-time cross-exchange (Binance / Kraken) order book scanner and
arbitrage-spread detector, in C++20.

## Architecture

```
BinanceClient (own thread, own io_context)  --\
  '-- REST snapshot fetch on a dedicated       -->  moodycamel::ConcurrentQueue<MarketEvent>  -->  ArbitrageEngine (own thread)
      thread, never blocks the io_context                                                            |-- OrderBook (Binance) -- sync state machine, U/u bridging
KrakenClient  (own thread, own io_context)  --/                                                       |-- OrderBook (Kraken)  -- sync state machine, checksum-validated
  '-- native "type":"snapshot" message                                                                `-- spread check -> spdlog
      handles its own sync, no REST needed
```

- **Networking:** `Boost.Beast`/`Boost.Asio`, one WebSocket connection and
  one dedicated thread per exchange.
- **JSON:** `simdjson` (`ondemand` API), one reused parser instance per
  client. Prices/quantities go straight from `simdjson`'s `string_view`
  into `std::from_chars` (`FastParse.hpp`) -- no `std::string`/`std::stod`
  round-trip on the hot path.
- **Thread handoff:** `moodycamel::ConcurrentQueue`. Delta events are
  trivially-copyable and allocation-free; snapshot events (rare, once per
  connect) carry a `shared_ptr<SnapshotData>`.
- **Order book:** two preallocated, 64-byte-aligned fixed arrays (bids desc,
  asks asc) per exchange. The strategy thread is their only reader and writer,
  so the hot path has neither locks nor node allocations.
- **Logging:** `spdlog`.
- **Decision gate:** depth-weighted VWAP, per-venue taker fees, an explicit
  slippage buffer, lot-step truncation, and minimum-order checks precede every
  execution request. A raw crossed quote alone is never sufficient.
- **Telemetry:** ingress, parse, dequeue, and decision cycle stamps use the
  processor counter for relative latency profiling without wall-clock calls.

## Sync state machine

`OrderBook` implements `Disconnected -> Buffering -> Snapshotting ->
Synced`:

1. Deltas arriving before a snapshot is applied are buffered (capped at
   `OrderBook::kMaxBufferedEvents = 5000` -- if that fills before the
   snapshot arrives, the sync attempt aborts rather than growing the
   buffer unboundedly).
2. **Binance:** `BinanceClient::onConnected()` fires a REST
   `GET /api/v3/depth` snapshot request on a dedicated background thread
   (deliberately *not* the client's own `io_context` -- a blocking
   synchronous HTTP call there would stall the WebSocket's async read
   loop and risk Binance dropping the connection if the OS recv buffer
   fills while waiting on the response).
3. **Kraken:** no REST call needed -- Kraken's v2 book channel sends a
   full `"type":"snapshot"` message as the first message after
   subscribing; `KrakenClient` handles that case directly.
4. On snapshot arrival, `OrderBook::applySnapshot()` drops any buffered
   delta already covered by the snapshot, validates that the first
   surviving delta actually bridges it (Binance's `U <= lastUpdateId+1 &&
   u >= lastUpdateId+1` rule), then drains the rest -- checking that each
   *message* (not each individual price-level event -- see note below)
   picks up exactly where the previous one left off.
5. Any bridging failure, buffer overflow, sequence gap in steady state, or
   (Kraken only) checksum mismatch sets `needsResync()`. `ArbitrageEngine`
   checks this after every batch, calls the corresponding
   `ExchangeClient::forceReconnect()` (posted onto that client's own
   `io_context`, since the strategy thread doesn't own the socket), and
   resets the book to start over.

**Message vs. level granularity:** a single Binance/Kraken message can
carry several price-level changes. `BinanceClient`/`KrakenClient` push one
`MarketEvent` per level, but all levels from the same message share that
message's `first_update_id`/`final_update_id` (Binance's `U`/`u`; for
Kraken, both fields are the same locally-incremented counter). Sequence
continuity is checked once per *message* (when `final_update_id` changes),
not once per level -- this tripped us up during development, since
checking it per-level falsely flags a gap on the second level of every
multi-level message.

## Kraken checksum

Kraken ships a CRC32 over the top-10 price levels with every snapshot and
update message. `KrakenChecksum.hpp`/`.cpp` implements the documented
algorithm (strip `.` and leading zeros from price/qty, concatenate
asks-then-bids, CRC32), and `OrderBook::computeChecksum()` runs it against
the live book once a message carrying a checksum has been fully applied.

`tests/kraken_checksum_test.cpp` validates this against Kraken's own
[documented worked example](https://docs.kraken.com/api/docs/guides/spot-ws-book-v2/)
(expected result `3310070434`) plus the canonical CRC-32 check string
(`"123456789"` -> `0xCBF43926`). Build and run with:

```powershell
cmake --build build --target kraken_checksum_test
ctest --test-dir build -R kraken_checksum
```

**Precision, live-fetched, not hardcoded:** the checksum needs Kraken's
*exact* wire-format strings (trailing zeros included -- `"0.10000000"`,
not `"0.1"`), which means it needs to know the pair's price/qty decimal
precision. `TradingRulesLoader::fetchKrakenTradingRules()` pulls
`pair_decimals`/`lot_decimals` from Kraken's `AssetPairs` endpoint at
startup and stores them on `TradingRules::price_decimals`/`qty_decimals`;
`ArbitrageEngine::validateChecksumIfPresent()` uses those live values, not
a hardcoded constant. `KrakenClient::kPriceDecimals`/`kQtyDecimals` (1/8)
still exist as the documented fallback if that live fetch fails, and as a
fallback default baked into `TradingRules` itself -- but they're no longer
the active source of truth, which is what actually matters for scaling
beyond this scaffold's single hardcoded pair.

**Full-depth guard:** `OrderBook::computeChecksum()` requires at least 10
levels on *each* side before attempting validation, not merely a
non-empty book. Kraken's checksum always reflects their full top-10 on
both sides; checksumming a locally-thinner book (plausible momentarily
right after a fresh sync, before enough levels have arrived) isn't a
desync signal at all -- it's guaranteed to mismatch regardless of whether
the book is actually correct, since it's comparing a checksum over fewer
levels against one computed over exactly 10+10. An earlier version of
this guard only checked for non-zero counts, which could produce exactly
that kind of false-positive mismatch immediately after connecting.
`tests/order_book_test.cpp`'s `testChecksumRequiresFullDepth()` covers
this directly.

## Build

Dependencies pulled automatically via `FetchContent`: simdjson,
concurrentqueue, spdlog.

Boost and OpenSSL are **not** vendored (too large / better handled by your
system package manager or vcpkg):

```powershell
# using vcpkg
vcpkg install boost-beast boost-asio openssl

cmake -B build -S . -DCMAKE_TOOLCHAIN_FILE=<vcpkg-root>/scripts/buildsystems/vcpkg.cmake
cmake --build build --config Release
```

## Run

```powershell
.\build\Release\hft_scanner.exe
```

It connects to Binance's `btcusdt@depth` stream and Kraken's `book`
channel for `BTC/USD`, maintains both books locally through the sync flow
above, and logs a warning line only when a depth-weighted trade remains
profitable after both taker fees and the configured slippage buffer. The
minimum net edge is 5bps by default (set in `main.cpp`).

### Performance and capture switches

All performance-impacting runtime switches are opt-in:

```
HFT_BUSY_SPIN=1                  # strategy uses _mm_pause() while the queue is empty
HFT_PIN_THREADS=1                # best-effort core affinity for network/strategy workers
HFT_RECORD_PATH=run.hftcap       # asynchronously capture binary raw WS frames
```

`ReplayClient::replay()` consumes a `.hftcap` file and feeds its raw frames
to a supplied parser callback with either original timing or no waits. The
capture writer stays off the network I/O path and uses simple RLE only when it
reduces a frame; deterministic replay never depends on an external codec.

### Account reconciliation and inventory floor

When live execution is explicitly enabled, `AccountReconciler` polls Binance
`/api/v3/account` and Kraken `/0/private/Balance` immediately and then every
30 seconds. `InventoryManager` fails closed until both replies arrive, checks
the buy venue's quote funds and sell venue's base funds, and rejects any
attempt that would take either side below 15% of its initial allocation.

## Execution & risk layer

Execution is now implemented, but **off by default**. Setting
`HFT_ENABLE_EXECUTION=1` (plus all four API credential env vars) is
required to place real orders; with nothing set, `hft_scanner` only
detects and logs spreads, same as before. Read `main.cpp`'s comment block
above the execution wiring before ever turning this on.

**Environment variables** (never hardcode these, never paste them into a
chat or commit them):

```
BINANCE_API_KEY, BINANCE_API_SECRET
KRAKEN_API_KEY,  KRAKEN_API_SECRET
HFT_ENABLE_EXECUTION=1   # opt-in switch
```

### RiskManager -- the one gate every order passes through

`RiskManager::approve()` is called before any order is placed and enforces
(see `RiskLimits` in `RiskManager.hpp`, defaults set deliberately small in
`main.cpp`): a hard cap on simultaneously open orders, a token-bucket
order-rate limit, and a hard notional exposure ceiling. A separate
condition -- exposure already committed (via fills) exceeding the ceiling,
or too many consecutive rejects -- trips a **kill switch**
(`RiskKillSwitch`, thrown, not a silent flag) that latches until
`resetKillSwitch()` is called explicitly. `tests/risk_manager_test.cpp`
exercises all of these paths with real assertions, not just inspection.

**Design choice: exception, not `std::exit(1)`.** The kill switch throws
`RiskKillSwitch` rather than calling `std::exit()` directly, so it
propagates to a well-defined catch point (each thread's entry lambda in
`main.cpp`) where the process can log, signal every other thread to stop,
and join them cleanly before exiting -- `std::exit()` from deep inside a
library skips destructors and stack unwinding, which is a worse failure
mode than the risk condition it's trying to protect against.

### Order lifecycle & the "legging" problem

`ExecutionEngine` fires both legs of an arbitrage attempt, tracks each via
its own `client_order_id` (see `OrderTypes.hpp`), and watches for the
dangerous case: one leg fills, the other doesn't. If that's detected with
both legs in a terminal state, it immediately fires an opposite-direction
market order on the filled exchange to flatten (`flattenLeg()`).

**What this does:** if one leg is *still pending* (not yet terminal) after
`kAttemptTimeout` (2s) while the other has already resolved,
`checkAttemptTimeouts()` doesn't immediately assume the worst. It calls
`IExecutionClient::queryOrderStatusAsync()` to ask the exchange directly
(REST, not the possibly-dropped WS stream) what actually happened --
the common cause of a "stuck" leg is a dropped ack/fill message, not a
genuinely stuck order. Only if that reconciliation itself doesn't resolve
things within `kReconciliationTimeout` (3s) does it fall back to throwing
`RiskKillSwitch` and halting.

**Kraken's reconciliation goes one step further:** before concluding an
order "not found in OpenOrders or ClosedOrders" is safe to treat as
never-happened, `KrakenExecutionClient::queryOrderStatusAsync()` actively
sends `cancel_order` for it first (by `order_userref`, which is known
client-side regardless of whether the original ack ever arrived), waits
briefly, then re-checks. This closes the specific race where `OpenOrders`
is a listing snapshot that might not yet reflect an order accepted only
moments earlier: rather than *assuming* it's safe to treat as dead, this
actively tries to kill it first. If it was genuinely still resting, the
cancel kills it for real before we conclude anything; if it never existed,
the cancel is a harmless no-op.

**Residual gap, stated plainly:** that cancel is still fire-and-forget --
the code sends it and sleeps a fixed 300ms before re-checking, rather than
correlating and awaiting the specific `cancel_order` response over the WS
channel. This meaningfully shrinks the race window (the cancel is sent and
given time to land before any conclusion is drawn) but doesn't eliminate
it the way a fully response-correlated round trip would. Binance doesn't
have the equivalent gap: its `GET /api/v3/order` is a direct, targeted,
account-scoped lookup rather than a listing scan, so it doesn't carry the
same propagation-lag risk and a cancel-first step wouldn't add anything
there.

### Execution transport

- **Binance:** `BinanceExecutionClient` uses the WS Trading API
  (`wss://ws-api.binance.com:443/ws-api/v3`, `order.place`), HMAC-SHA256
  signed per Binance's documented scheme (verified against
  [their docs](https://developers.binance.com/docs/binance-spot-api-docs/websocket-api/trading-requests)
  during development). Requests `newOrderRespType: FULL` so fill info
  comes back synchronously in the response, sidestepping the need for a
  separate `listenKey` User Data Stream for this scaffold's market-order-only
  flow.
- **Kraken:** `KrakenExecutionClient` first makes a signed REST call to
  `/0/private/GetWebSocketsToken` (Kraken's classic API-Sign scheme:
  `HMAC-SHA512(base64_decode(secret), path + SHA256(nonce + post_data))`,
  base64-encoded) to get a short-lived trading token, then connects to
  `wss://ws-auth.kraken.com/v2` and sends `add_order`.
- Both signing schemes are checked against RFC 4231's published HMAC test
  vectors in `tests/signing_test.cpp` -- same "don't trust a crypto
  primitive without an external oracle" discipline as the Kraken checksum
  test.

**Kraken execution reports:** the authenticated connection subscribes to the
`executions` channel and translates correlated `order_status`, `last_qty`,
and `last_price` updates into `OrderEvent`s. Its exact live schema still must
be validated on a Kraken test environment before it is trusted with capital.

**Kraken token refresh:** the WS trading token is refreshed asynchronously
every 10 minutes while the authenticated connection remains up. The current
token is protected independently from the socket I/O thread, so the refresh
does not pause execution reports.

## Testnet validation

**Binance has a real, well-documented Spot Testnet; Kraken does not have
one for Spot.** Kraken's only sandbox environment
(`demo-futures.kraken.com`) is for Futures -- there is currently no way
to safely pre-validate the Kraken execution path against anything other
than a real (ideally very small, tightly risk-limited) live order.

```
HFT_USE_TESTNET=1              # points Binance market data + execution at testnet
HFT_TESTNET_PLACE_TEST_ORDER=1 # additionally fires one real diagnostic order
```

With `HFT_USE_TESTNET=1`:

- `BinanceClient` connects to `wss://stream.testnet.binance.vision/ws`
  and `https://testnet.binance.vision` (market data + REST snapshot)
  instead of production.
- `BinanceExecutionClient` connects to
  `wss://ws-api.testnet.binance.vision/ws-api/v3` and
  `https://testnet.binance.vision` (WS trading + REST
  reconciliation/balance queries) instead of production. All hostnames
  verified against Binance's testnet docs during development, not
  assumed.
- **`KrakenExecutionClient`, `AccountReconciler`, and the full dual-leg
  `ExecutionEngine` are never constructed in this mode**, regardless of
  what Kraken credentials are present in the environment. An arbitrage
  attempt inherently needs both legs, and there's no safe way to exercise
  Kraken's -- so testnet mode deliberately narrows to "validate Binance's
  execution wire protocol in isolation," not "paper-trade the full
  strategy." Kraken's market-data client still runs normally (it's public
  and read-only, so there's no capital risk either way).
- `binance_exec` runs standalone in this mode -- connected and
  authenticated, but not wired into `ExecutionEngine`, so nothing calls
  `placeMarketOrder()` on it automatically. A dedicated drain thread logs
  every `OrderEvent` it produces (nothing else would consume them, since
  the normal consumer is `ExecutionEngine::pollEvents()`, which doesn't
  exist in this mode).

Adding `HFT_TESTNET_PLACE_TEST_ORDER=1` fires exactly one small market BUY
(quantity from the live-fetched `TradingRules::min_quantity` when
available) a few seconds after connecting, using Binance's free virtual
testnet funds -- this is what actually exercises the full
sign -> `order.place` -> parse-response round trip concretely, rather than
just confirming the socket connects.

## Known gaps (read before trusting this with real orders)

1. **Reconnect backoff** is exponential with jitter (`Backoff.hpp`'s
   `ReconnectBackoff`, 500ms base, 30s cap) across all four WS clients
   (two market data, two execution), and the Binance snapshot fetch
   retries with the same backoff on failure (e.g. an HTTP 429) instead of
   giving up after one attempt. Not yet load-tested against an actual
   sustained outage -- the logic is straightforward but unexercised
   outside of reasoning through it.
2. **Kraken's cancel-before-conclude reconciliation step is fire-and-forget,
   not response-correlated** -- see the "Residual gap" note under Order
   lifecycle & the "legging" problem above. It sends `cancel_order` and
   sleeps a fixed 300ms rather than awaiting and parsing that specific
   response, so it shrinks but doesn't fully close the race it targets.
3. **Only market orders.** No limit orders, no general cancel support
   beyond the one targeted use in reconciliation above -- a deliberate
   scope limit, but means there's no way to bound slippage on either leg
   beyond the exchange's own market-order protections.
4. **Tested in isolation, not end-to-end.** Every piece with a
   verifiable "ground truth" (CRC32 against Kraken's worked example,
   HMAC against RFC 4231, RiskManager's limit logic, the order-book
   array's capacity-eviction path) has a real regression test.
   `HFT_USE_TESTNET=1`/`HFT_TESTNET_PLACE_TEST_ORDER=1` (see "Testnet
   validation" above) now let Binance's order-placement wire protocol be
   validated against a live connection. Kraken's cannot be validated this
   way at all -- no Spot sandbox exists -- so Kraken's `executions`
   channel field names, `add_order`/`cancel_order`/`OpenOrders`/
   `ClosedOrders` response shapes, and the full sync-then-execute flow
   under real network conditions remain unexercised from here.

## Remaining production work

1. Validate Binance's live execution path via `HFT_USE_TESTNET=1` +
   `HFT_TESTNET_PLACE_TEST_ORDER=1` (see "Testnet validation" above).
   Kraken has no equivalent sandbox to validate against -- its execution
   path can only be checked against production, starting with very small
   orders under tight `RiskLimits`. The unit tests cover deterministic
   book, rules, replay, signing, checksum, and risk behaviour; none of
   that substitutes for exercising live exchange schemas.
