// Regression tests for the Kraken WS v2 book checksum implementation.
//
// No test framework dependency (asserts + a manual runner) to keep the
// build simple. Run via `ctest` after building, or execute the
// kraken_checksum_test binary directly.
#include "KrakenChecksum.hpp"

#include <cassert>
#include <cstdio>
#include <string>
#include <vector>

using hft::kraken::computeBookChecksum;
using hft::kraken::crc32;
using hft::kraken::formatFixed;
using hft::kraken::formatLevelForChecksum;

namespace {

int g_failures = 0;

void check(bool cond, const char* what) {
    if (!cond) {
        std::fprintf(stderr, "FAILED: %s\n", what);
        ++g_failures;
    } else {
        std::printf("ok: %s\n", what);
    }
}

// --- 1. String formatting, in isolation ---------------------------------
void testStripping() {
    check(formatLevelForChecksum("45285.2", "0.00100000") == "452852100000",
          "strip: price/qty from docs' step-by-step example");
    check(formatLevelForChecksum("0.05000", "0.00000500") == "5000500",
          "strip: leading-zero-heavy price and qty");
}

// --- 2. formatFixed round-trips a double at known precision --------------
void testFormatFixed() {
    check(formatFixed(45283.5, 1) == "45283.5", "formatFixed: 1 decimal");
    check(formatFixed(0.1, 8) == "0.10000000", "formatFixed: 8 decimals, trailing zeros");
    check(formatFixed(1.54582015, 8) == "1.54582015", "formatFixed: 8 significant decimals");
}

// --- 3. crc32 against a known standard test vector ------------------------
void testCrc32KnownVector() {
    // "123456789" is the canonical CRC-32/ISO-HDLC (zlib-compatible) check
    // value used to validate implementations against the spec.
    check(crc32("123456789") == 0xCBF43926u, "crc32: standard check string \"123456789\"");
}

// --- 4. Full pipeline against Kraken's own documented worked example -----
// Source: https://docs.kraken.com/api/docs/guides/spot-ws-book-v2/
// This is the single most important test in this file: it's the only
// value in this whole checksum implementation actually confirmed against
// Kraken's own docs rather than derived from our own understanding of the
// spec, so it's the test that would catch a subtly-wrong implementation.
void testKrakenWorkedExample() {
    std::vector<std::pair<double, double>> asks = {
        {45285.2, 0.00100000}, {45286.4, 1.54571953}, {45286.6, 1.54571109},
        {45289.6, 1.54560911}, {45290.2, 0.15890660}, {45291.8, 1.54553491},
        {45294.7, 0.04454749}, {45296.1, 0.35380000}, {45297.5, 0.09945542},
        {45299.5, 0.18772827},
    };
    std::vector<std::pair<double, double>> bids = {
        {45283.5, 0.10000000}, {45283.4, 1.54582015}, {45282.1, 0.10000000},
        {45281.0, 0.10000000}, {45280.3, 1.54592586}, {45279.0, 0.07990000},
        {45277.6, 0.03310103}, {45277.5, 0.30000000}, {45277.3, 1.54602737},
        {45276.6, 0.15445238},
    };

    uint32_t result = computeBookChecksum(asks, bids, /*price_decimals=*/1, /*qty_decimals=*/8);
    check(result == 3310070434u, "computeBookChecksum: matches Kraken's documented example");
}

} // namespace

int main() {
    testStripping();
    testFormatFixed();
    testCrc32KnownVector();
    testKrakenWorkedExample();

    if (g_failures > 0) {
        std::fprintf(stderr, "\n%d test(s) FAILED\n", g_failures);
        return 1;
    }
    std::printf("\nall tests passed\n");
    return 0;
}
