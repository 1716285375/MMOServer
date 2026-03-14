#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mmo::common::protocol {

using Payload = std::map<std::string, std::string>;

[[nodiscard]] std::string serialize_payload(const Payload& payload);
[[nodiscard]] Payload parse_payload(std::string_view encoded);
[[nodiscard]] std::optional<std::string> get_string(const Payload& payload, std::string_view key);
[[nodiscard]] std::optional<std::uint64_t> get_u64(const Payload& payload, std::string_view key);
[[nodiscard]] std::optional<int> get_int(const Payload& payload, std::string_view key);
[[nodiscard]] std::optional<bool> get_bool(const Payload& payload, std::string_view key);
[[nodiscard]] std::string join_u64_list(const std::vector<std::uint64_t>& values);
[[nodiscard]] std::vector<std::uint64_t> split_u64_list(std::string_view encoded);

}  // namespace mmo::common::protocol
