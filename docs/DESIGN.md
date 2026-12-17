# Design notes

Reference documentation for non-obvious decisions in this codebase --
read this when something looks surprising before "fixing" it. For
build/run instructions and current status, see the main `README.md`. For
a chronological record of what changed and why, see `CHANGELOG.md`.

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
continuity is checked once per *message* (when `final_update_id`
changes), not once per level -- checking it per-level falsely flags a gap
on the second level of every multi-level message.

## Kraken checksum

Kraken ships a CRC32 over the top-10 price levels with every snapshot and
update message. `KrakenChecksum.hpp`/`.cpp` implements the documented
algorithm (strip `.` and leading zeros from price/qty, concatenate
asks-then-bids, CRC32), and `OrderBook::computeChecksum()` runs it against
the live book once a message carrying a checksum has been fully applied.

`tests/kraken_checksum_test.cpp` validates this against Kraken's own
[documented worked example](https://docs.kraken.com/api/docs/guides/spot-ws-book-v2/)
(expected result `3310070434`) plus the canonical CRC-32 check string
(`"123456789"` -> `0xCBF43926`).

**Precision is live-fetched, not hardcoded.** The checksum needs Kraken's
*exact* wire-format strings (trailing zeros included -- `"0.10000000"`,
not `"0.1"`), which means it needs the pair's price/qty decimal precision.
`TradingRulesLoader::fetchKrakenTradingRules()` pulls `pair_decimals`/
`lot_decimals` from Kraken's `AssetPairs` endpoint at startup and stores
them on `TradingRules::price_decimals`/`qty_decimals`;
`ArbitrageEngine::validateChecksumIfPresent()` uses those live values.
`KrakenClient::kPriceDecimals`/`kQtyDecimals` (1/8) exist only as a
documented fallback if that live fetch fails -- they are not the active
source of truth, which matters for scaling beyond this project's single
hardcoded pair.

**Full-depth guard.** `OrderBook::computeChecksum()` requires at least 10
levels on *each* side before attempting validation, not merely a
non-empty book. Kraken's checksum always reflects their full top-10 on
both sides; checksumming a locally-thinner book (plausible momentarily
right after a fresh sync) isn't a desync signal -- it's guaranteed to
mismatch regardless of whether the book is correct, since it compares a
checksum over fewer levels against one computed over exactly 10+10. See
`tests/order_book_test.cpp`'s `testChecksumRequiresFullDepth()`.

## RiskManager -- the one gate every order passes through

`RiskManager::approve()` is called before any order is placed and
enforces (see `RiskLimits` in `RiskManager.hpp`): a hard cap on
simultaneously open orders, a token-bucket order-rate limit, and a hard
notional exposure ceiling. A separate condition -- exposure already
committed (via fills) exceeding the ceiling, or too many consecutive
rejects -- trips a **kill switch** (`RiskKillSwitch`, thrown, not a
silent flag) that latches until `resetKillSwitch()` is called explicitly.

**Design choice: exception, not `std::exit(1)`.** The kill switch throws
`RiskKillSwitch` so it propagates to a well-defined catch point (each
thread's entry lambda in `main.cpp`), where the process can log, signal
every other thread to stop, and join them cleanly before exiting --
`std::exit()` from deep inside a library skips destructors and stack
unwinding, a worse failure mode than the risk condition it's protecting
against.

## Order lifecycle & the "legging" problem

`ExecutionEngine` fires both legs of an arbitrage attempt, tracks each via
its own `client_order_id`, and watches for the dangerous case: one leg
fills, the other doesn't. If detected with both legs in a terminal state,
it immediately fires an opposite-direction market order on the filled
exchange to flatten only the unhedged excess (`abs(buy_filled -
sell_filled)`, never the over-filled leg's whole quantity).

If one leg is *still pending* after `kAttemptTimeout` (2s) while the
other has resolved -- or if *both* legs are still pending -- `checkAttemptTimeouts()` doesn't assume the worst:
it calls `IExecutionClient::queryOrderStatusAsync()` to ask the exchanges
directly (REST, not the possibly-dropped WS stream), since the common
cause of a "stuck" leg is a dropped ack/fill message, not a genuinely
stuck order. Only if that reconciliation itself doesn't resolve within
`kReconciliationTimeout` (3s) does it fall back to `RiskKillSwitch`.
Flatten orders are tracked separately and get the same query-then-escalate
timeout path; a flatten that cannot be dispatched or is rejected escalates
immediately.

**Kraken's reconciliation goes one step further.** Before concluding an
order "not found in OpenOrders or ClosedOrders" is safe to treat as
never-happened, `KrakenExecutionClient::queryOrderStatusAsync()` actively
sends `cancel_order` for it first (by `order_userref`, known client-side
regardless of whether the original ack ever arrived), waits briefly, then
re-checks. This closes the race where `OpenOrders` is a listing snapshot
that might not yet reflect an order accepted moments earlier -- rather
than assuming it's safe to treat as dead, this tries to kill it first.

**Residual gap:** that cancel is fire-and-forget -- it sends and sleeps a
fixed 300ms before re-checking, rather than correlating and awaiting the
specific `cancel_order` response. This shrinks the race window but
doesn't eliminate it the way a fully response-correlated round trip
would. Binance doesn't have this gap: its `GET /api/v3/order` is a
direct, account-scoped lookup, not a listing scan.

## Execution transport

- **Binance:** `BinanceExecutionClient` uses the WS Trading API
  (`wss://ws-api.binance.com:443/ws-api/v3`, `order.place`), HMAC-SHA256
  signed per Binance's documented scheme. Requests
  `newOrderRespType: FULL` so fill info comes back synchronously,
  sidestepping the need for a separate `listenKey` User Data Stream for
  this project's market-order-only flow.
- **Kraken:** `KrakenExecutionClient` first makes a signed REST call to
  `/0/private/GetWebSocketsToken` (Kraken's classic API-Sign scheme:
  `HMAC-SHA512(base64_decode(secret), path + SHA256(nonce + post_data))`,
  base64-encoded) to get a short-lived trading token, then connects to
  `wss://ws-auth.kraken.com/v2` and sends `add_order`. The authenticated
  connection subscribes to the `executions` channel for fill/status
  updates. The trading token is refreshed proactively every 10 minutes
  (Kraken documents a 15-minute expiry), protected by its own mutex so a
  refresh never blocks execution reports.
- Both signing schemes are checked against RFC 4231's published HMAC test
  vectors in `tests/signing_test.cpp`.

## Order-response parsing: BinanceOrderParsing / KrakenOrderParsing

Both exchanges' request-building and response-parsing logic live in their
own small modules (`BinanceOrderParsing.hpp`/`.cpp`,
`KrakenOrderParsing.hpp`/`.cpp`) rather than inline inside the execution
clients.

**Binance:** `parseMessage()` (the WS `order.place` response) and
`queryOrderStatusAsync()` (the REST reconciliation fallback) parse the
same fields out of responses with the same shape. Before extraction, that
logic was duplicated in both places -- which is why a real bug (see
`CHANGELOG.md`) needed the identical fix applied twice.
`extractBinanceOrderFillFields()` is now a single template, usable on
either a bare top-level document (REST) or an already-navigated `result`
value (the nested WS-envelope shape), so the two call sites structurally
cannot drift apart again.

**Kraken:** extracted specifically because no Spot sandbox exists to
validate against live -- see `CHANGELOG.md` for what fixture-testing this
found. Pure functions with no network dependency, covering `add_order`/
`cancel_order` request building and `add_order`/`executions`-channel/
`OpenOrders`/`ClosedOrders`/`Balance` response parsing.

**What fixture tests do and don't prove:** they catch wrong field names,
wrong types, and wrong logic -- the exact class of bug found twice on the
Binance side. They do not catch anything about the actual live socket:
TLS handshake behavior, real timing, or whether Kraken's documented
schema still matches what they actually send today. That gap only closes
via a live connection.
