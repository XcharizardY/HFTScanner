# Changelog

Chronological record of notable changes, especially real bugs found and
fixed. For current architecture/design rationale, see `docs/DESIGN.md`.
For current build/run instructions and status, see `README.md`.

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
