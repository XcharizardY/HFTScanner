#pragma once

#include <string>
#include <string_view>

namespace hft::crypto {

// Binance: HMAC-SHA256 of the request payload, lowercase hex. Used for
// both the WS API's order.place `signature` param and, if you add it
// later, REST signed endpoints.
std::string hmacSha256Hex(std::string_view key, std::string_view data);

// Kraken: their REST signing scheme is API-Sign = HMAC-SHA512(
//   base64_decode(api_secret),
//   uri_path + SHA256(nonce + post_data)
// ), base64-encoded. hmacSha512Base64 provides the outer HMAC step;
// sha256 (below) provides the inner hash. See KrakenExecutionClient for
// how they're composed -- this split mirrors Kraken's own documented
// algorithm so each piece can be checked against a known vector
// independently (see tests/signing_test.cpp).
std::string hmacSha512Base64(std::string_view key, std::string_view data);

// Raw HMAC-SHA512 as hex, exposed mainly for testing against a known
// vector -- hmacSha512Base64 above is what KrakenExecutionClient
// actually uses.
std::string hmacSha512Hex(std::string_view key, std::string_view data);

std::string sha256Raw(std::string_view data); // raw bytes, not hex -- for feeding into HMAC
std::string base64Encode(std::string_view data);
std::string base64Decode(std::string_view data);

} // namespace hft::crypto
