# Changelog

Chronological record of notable changes, especially real bugs found and
fixed. For current architecture/design rationale, see `docs/DESIGN.md`.
For current build/run instructions and status, see `README.md`.

## 2026-12-17 -- Execution safety fixes

Closed the highest-risk gaps between the risk gate and what actually
reaches the exchange:

1. **Execution housekeeping starved on a quiet feed.** `ArbitrageEngine`
   only polled order events and ran `checkAttemptTimeouts()` when market
   events arrived. A dropped ack or a dead feed left events unread and
   leg timeouts unfired. Both now run on every loop iteration.
2. **Two-leg risk accounting was off by ~2x.** `tryExecuteArbitrage()`
   approved one leg's notional and then booked both, so a $50 cap
   permitted ~$100. Approval now checks the combined two-leg notional, and
   `RiskManager::onFill()` converts each filled portion of a reservation
   to actual fill notional so slippage reaches the exposure ceiling (and
   can trip the kill switch). Closing an order releases its complete
   booked contribution once; partial fills, overfills, and fills at a
   worse price are covered by tests.
3. **Partial-fill flattening over-corrected.** `evaluateAttempt()` now
   flattens only `abs(buy_filled - sell_filled)` on the over-filled leg,
   not that leg's entire filled quantity (which left the position flipped
   by the hedged amount).
4. **Both-legs-pending attempts never timed out.** If acks/fills were
   dropped on both legs, neither timeout branch fired and the attempt plus
   two open-order slots leaked forever. Both legs are now reconciled
   directly after the timeout, escalating to `RiskKillSwitch` if
   inconclusive.
5. **Flatten orders were fire-and-forget.** Flatten orders now have their
   own lifecycle tracking: dispatch failure and exchange rejection escalate
   immediately, and an unresolved flatten gets the same direct-query then
   kill-switch timeout path as an arbitrage leg. A failed buy-leg dispatch
   no longer fires the sell leg; both synthetic rejects release their risk
   reservations.
6. **Execution WebSocket writes raced with reconnects.** `placeMarketOrder()`
   called `ws_->write()` from the strategy thread while the I/O thread could
   replace `ws_` during reconnect (and while the read loop was active). Both
   execution clients now marshal every write onto their `io_context` thread
   via `writeOnIoThread()` with a bounded wait, and clean up request-id
   correlation on failed dispatch.

Tests added: `tests/execution_engine_test.cpp` (fake-client coverage of the
two-leg gate, partial-fill flatten sizing, both-pending timeout, flatten
dispatch failure/rejection/no-ack, and one-leg dispatch failures) plus new
fill-accounting cases in `tests/risk_manager_test.cpp`.

## 2026-11-30 -- Codebase audit and robustness fixes

Whole-tree review of the source, headers, tests, and build flags. The
audit found one live parsing bug plus several shutdown/reconnect hazards:

1. **Kraken `ClosedOrders` silently zeroed `vol_exec`/`price`.** Kraken's
   REST API returns these decimals as JSON strings (`"0.00010000"`), and
   `findKrakenClosedOrder()` read them with simdjson's `.get(double&)`,
   which leaves the destination at `0.0` on a type mismatch. A reconciled
   Kraken fill therefore looked like a canceled/no-fill order. The parser
   now accepts either shape via a shared `readJsonNumberField()` helper.
   Regression tests cover string fields (the real REST shape), numeric
   fields, and absent fields.
2. **Binance reconciliation misclassified every non-200 as "never
   received".** Only Binance error code `-2013` means the order does not
   exist. Auth failures, rate limits, and 5xx responses say nothing about
   whether an order is live, and synthesizing `Rejected` for them could
   make `ExecutionEngine` re-send a possibly-resting leg. Non-`-2013`
   failures are now logged as inconclusive and left to the secondary
   timeout. Covered by `binance_order_parsing_test`.
3. **Reconnect reused a dead transport.** A Beast websocket/SSL stream
   cannot be reused after a read error (the old socket is still open and
   the SSL object remains established), so reconnecting in place failed.
   All three clients now hold the stream in `std::optional` and rebuild it
   on every connect attempt, discarding buffered bytes from the previous
   connection.
4. **Detached background threads could outlive their client.** REST
   reconciliation/balance queries, the Kraken token refresh, and Binance's
   snapshot retry loop were detached while capturing `this`. They are now
   tracked by `BackgroundTasks`; `stop()` waits for them, and new tasks
   are refused once shutdown begins. REST calls have socket deadlines and
   the snapshot retry sleep is sliced so shutdown stays bounded.
5. **Data races on client state.** `stopping_`/`connected_` are now
   `std::atomic<bool>` in both execution clients; the racy foreign-thread
   `token_refresh_timer_->cancel()` was removed (stopping the io_context
   is sufficient). `ExchangeClient::stop()` is virtual so derived clients
   can join their tasks.
6. **Build warnings.** Guarded `NOMINMAX`, replaced MSVC-flagged
   `std::getenv` with `_dupenv_s`, and defined `_WIN32_WINNT=0x0601` for
   Boost.Asio. Also value-initialized `ExchangeId`/`OrderSide`/`OrderState`
   fields and corrected stale comments about `MarketEvent` trivial
   copyability, Kraken's subscription depth/checksum location, and
   per-pair precision.

## 2026-09-01 -- Binance testnet validation

First live exercise of the execution path, via `HFT_USE_TESTNET=1` +
`HFT_TESTNET_PLACE_TEST_ORDER=1`. Confirmed working end to end: a real
order (`BUY 0.0001 BTCUSDT`) came back `state=Filled,
filled_qty_delta=0.0001, fill_price=77282.06` -- correct quantity, a
plausible real BTC price. Getting there caught two real bugs that no
amount of reading Binance's docs surfaced, only actually running the code
did:

1. **Scientific-notation quantity.** `quantity` was formatted by
   inserting a raw `double` into an `ostringstream`, which defaults to
   scientific notation for small magnitudes (`0.00001` -> `"1e-05"`).
   Binance's parameter regex rejects that. Worse: the signature was
   separately computed via `std::to_string(quantity)` (fixed notation),
   so the signature and the JSON body were built from two *different*
   string representations of the same value -- a latent broken-signature
   bug, not just a formatting one. Fixed by formatting `quantity` to a
   single canonical fixed-precision string once and using that exact
   string in both places.
2. **`executedQty`/`cummulativeQuoteQty` are JSON strings, not numbers.**
   Confirmed against Binance's own documented example responses
   (`"executedQty": "0.00000000"`). Reading them directly as JSON numbers
   via simdjson's `.get(double&)` fails silently against a string --
   wrong type, no exception, the value just stays at its default `0.0`.
   Produced exactly the symptom above before the fix: a genuinely filled
   order reporting `filled_qty_delta=0, fill_price=0` -- correct status,
   silently wrong fill data, invisible to `RiskManager`,
   `InventoryManager`, and `ExecutionEngine`'s legging detection, all of
   which trust `filled_qty_delta`.
3. A related, lower-stakes bug in the diagnostic itself: the one-shot
   test order was originally sized to `TradingRules::min_quantity` alone
   (`0.00001 BTC`), which satisfies the `LOT_SIZE` filter but not
   `NOTIONAL` (worth roughly $1-2 against a $5 minimum) -- rejected with
   `Filter failure: NOTIONAL`. Fixed by flooring the diagnostic quantity
   at `0.0001 BTC` in addition to `min_quantity`.

Both (1) and (2) motivated extracting `BinanceOrderParsing.hpp`/`.cpp` out
of `BinanceExecutionClient` -- the response-parsing logic was duplicated
between the WS `order.place` handler and the REST reconciliation fallback,
which is exactly why (2) needed the identical fix applied twice before it
was actually fixed everywhere. `extractBinanceOrderFillFields()` is now a
single template shared by both call sites, with regression coverage in
`tests/binance_order_parsing_test.cpp` including a fixture reconstructed
from this run's actual response.

## Kraken execution-path fixture testing

No Kraken Spot sandbox exists (their only demo environment,
`demo-futures.kraken.com`, is Futures-only). `KrakenOrderParsing.hpp`/
`.cpp` extracts request-building and response-parsing into pure,
network-free functions, tested against fixtures built from Kraken's
documented schemas (`tests/kraken_order_parsing_test.cpp`) as the closest
available substitute for live validation. Along the way, caught and fixed
a real bug in an earlier pass of `KrakenExecutionClient`: Kraken's
`order_userref` field is a 32-bit integer, not a string -- an earlier
version sent the client's string `client_order_id` into it directly. Now
tracked as a locally-generated `uint32_t` (queryable via `OpenOrders`/
`ClosedOrders` even if the original WS ack was dropped), with the string
`client_order_id` carried separately in Kraken's `cl_ord_id` field.

## Array-based `OrderBook` rewrite

Replaced `std::map`-backed order book storage with fixed-capacity sorted
arrays (`OrderBook::kMaxLevels = 1024`) and removed the `shared_mutex` --
the book is genuinely single-writer/single-reader-same-thread (only
`ArbitrageEngine`'s strategy thread ever touches it), so the mutex was
unneeded overhead. The array-eviction-at-capacity logic (inserting a new
level while already at `kMaxLevels`, correctly displacing the prior worst
level) is covered directly in `tests/order_book_test.cpp`, since it's
exactly the kind of code that would corrupt the book silently rather than
crash if wrong.

## Message-vs-level sequence continuity fix

Binance/Kraken messages can carry multiple price-level changes sharing a
single sequence pair (Binance's `U`/`u`). An early version of
`OrderBook::applyDelta()`'s continuity check ran once per *level* rather
than once per *message*, which falsely flagged a sequence gap on the
second level of every multi-level message. Fixed to check continuity only
when `final_update_id` actually changes. See `docs/DESIGN.md`'s sync
state machine section.

## Kraken checksum full-depth guard

`OrderBook::computeChecksum()` originally returned a result as soon as
both book sides were non-empty. Kraken's checksum always reflects their
full top-10 on both sides, so validating against a locally-thinner book
(momentarily possible right after a fresh sync) produced guaranteed false
mismatches, indistinguishable from genuine desync. Fixed to require at
least 10 levels per side before attempting validation. Covered by
`testChecksumRequiresFullDepth()` in `tests/order_book_test.cpp`.
