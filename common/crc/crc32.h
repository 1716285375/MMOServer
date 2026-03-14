#pragma once

#include <cstdint>
#include <string_view>

namespace mmo::common::crc {

[[nodiscard]] std::uint32_t crc32(std::string_view data);

}  // namespace mmo::common::crc
