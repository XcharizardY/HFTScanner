#include "BinanceOrderParsing.hpp"

namespace hft {

OrderState mapBinanceOrderStatus(std::string_view status) {
    if (status == "NEW") return OrderState::Acknowledged;
    if (status == "PARTIALLY_FILLED") return OrderState::PartiallyFilled;
    if (status == "FILLED") return OrderState::Filled;
    if (status == "REJECTED") return OrderState::Rejected;
    if (status == "CANCELED") return OrderState::Canceled;
    if (status == "EXPIRED" || status == "EXPIRED_IN_MATCH") return OrderState::Expired;
    return OrderState::Unknown;
}

BinanceOrderFill parseBinanceOrderFill(std::string_view json_body) {
    simdjson::padded_string padded(json_body);
    simdjson::ondemand::parser parser;
    simdjson::ondemand::document doc = parser.iterate(padded);
    return extractBinanceOrderFillFields(doc);
}

} // namespace hft
