#include "common/protocol/payload.h"

#include <sstream>

#include "proto/payload.pb.h"

namespace mmo::common::protocol {

std::string serialize_payload(const Payload& payload) {
    mmo::proto::PayloadEnvelope envelope;
    auto* fields = envelope.mutable_fields();
    for (const auto& [key, value] : payload) {
        (*fields)[key] = value;
    }
    std::string output;
    envelope.SerializeToString(&output);
    return output;
}

Payload parse_payload(std::string_view encoded) {
    mmo::proto::PayloadEnvelope envelope;
    if (!envelope.ParseFromArray(encoded.data(), static_cast<int>(encoded.size()))) {
        return {};
    }

    Payload payload;
    for (const auto& [key, value] : envelope.fields()) {
        payload.emplace(key, value);
    }
    return payload;
}

std::optional<std::string> get_string(const Payload& payload, std::string_view key) {
    const auto iter = payload.find(std::string(key));
    if (iter == payload.end()) {
        return std::nullopt;
    }
    return iter->second;
}

std::optional<std::uint64_t> get_u64(const Payload& payload, std::string_view key) {
    const auto value = get_string(payload, key);
    if (!value.has_value()) {
        return std::nullopt;
    }
    try {
        return static_cast<std::uint64_t>(std::stoull(*value));
    } catch (...) {
        return std::nullopt;
    }
}

std::optional<int> get_int(const Payload& payload, std::string_view key) {
    const auto value = get_string(payload, key);
    if (!value.has_value()) {
        return std::nullopt;
    }
    try {
        return std::stoi(*value);
    } catch (...) {
        return std::nullopt;
    }
}

std::optional<bool> get_bool(const Payload& payload, std::string_view key) {
    const auto value = get_string(payload, key);
    if (!value.has_value()) {
        return std::nullopt;
    }
    if (*value == "1" || *value == "true") {
        return true;
    }
    if (*value == "0" || *value == "false") {
        return false;
    }
    return std::nullopt;
}

std::string join_u64_list(const std::vector<std::uint64_t>& values) {
    std::ostringstream stream;
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) {
            stream << ',';
        }
        stream << values[i];
    }
    return stream.str();
}

std::vector<std::uint64_t> split_u64_list(std::string_view encoded) {
    std::vector<std::uint64_t> values;
    std::string item;
    std::istringstream stream{std::string(encoded)};
    while (std::getline(stream, item, ',')) {
        if (item.empty()) {
            continue;
        }
        try {
            values.push_back(static_cast<std::uint64_t>(std::stoull(item)));
        } catch (...) {
            return {};
        }
    }
    return values;
}

}  // namespace mmo::common::protocol
