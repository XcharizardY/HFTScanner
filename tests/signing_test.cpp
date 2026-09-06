// Regression tests for the HMAC/base64 primitives Binance and Kraken
// order signing depend on. Uses RFC 4231's published test vectors as the
// oracle -- same rationale as the Kraken checksum test: don't trust a
// crypto primitive without checking it against a value nobody here
// computed by hand.
#include "Signing.hpp"

#include <cstdio>
#include <string>

using namespace hft::crypto;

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

// RFC 4231 Test Case 1: Key = 20 bytes of 0x0b, Data = "Hi There".
void testHmacRfc4231Case1() {
    std::string key(20, '\x0b');
    std::string data = "Hi There";

    check(hmacSha256Hex(key, data) ==
              "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
          "HMAC-SHA256: RFC 4231 test case 1");

    check(hmacSha512Hex(key, data) ==
              "87aa7cdea5ef619d4ff0b4241a1d6cb02379f4e2ce4ec2787ad0b30545e17cde"
              "daa833b7d6b8a702038b274eaea3f4e4be9d914eeb61f1702e696c203a126854",
          "HMAC-SHA512: RFC 4231 test case 1");
}

// RFC 4231 Test Case 2: Key = "Jefe", Data = "what do ya want for nothing?"
void testHmacRfc4231Case2() {
    std::string key = "Jefe";
    std::string data = "what do ya want for nothing?";

    check(hmacSha256Hex(key, data) ==
              "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
          "HMAC-SHA256: RFC 4231 test case 2");
}

void testBase64RoundTrip() {
    // RFC 4648 test vectors.
    check(base64Encode("") == "", "base64: empty string");
    check(base64Encode("f") == "Zg==", "base64: \"f\"");
    check(base64Encode("fo") == "Zm8=", "base64: \"fo\"");
    check(base64Encode("foo") == "Zm9v", "base64: \"foo\"");
    check(base64Encode("foobar") == "Zm9vYmFy", "base64: \"foobar\"");

    check(base64Decode("Zm9vYmFy") == "foobar", "base64: decode \"Zm9vYmFy\"");
    check(base64Decode("Zg==") == "f", "base64: decode with padding");

    // Round trip a binary-ish payload (includes a null byte and high bits).
    std::string binary = std::string("\x00\x01\xFF\x7F\x80", 5);
    check(base64Decode(base64Encode(binary)) == binary, "base64: round-trips binary data");
}

void testHmacSha512Base64UsableAsKrakenApiSign() {
    // Not a verified-against-Kraken vector (we don't have real API
    // credentials to test against), but confirms hmacSha512Base64
    // composes correctly with base64Encode -- i.e. that the two
    // independently-tested pieces above produce a sane combined result,
    // which is what KrakenExecutionClient actually calls.
    std::string key(20, '\x0b');
    std::string data = "Hi There";
    std::string b64 = hmacSha512Base64(key, data);
    std::string decoded_hex_len = std::to_string(base64Decode(b64).size());
    check(decoded_hex_len == "64", "HMAC-SHA512-base64: decodes back to 64 raw bytes");
}

} // namespace

int main() {
    testHmacRfc4231Case1();
    testHmacRfc4231Case2();
    testBase64RoundTrip();
    testHmacSha512Base64UsableAsKrakenApiSign();

    if (g_failures > 0) {
        std::fprintf(stderr, "\n%d test(s) FAILED\n", g_failures);
        return 1;
    }
    std::printf("\nall tests passed\n");
    return 0;
}
