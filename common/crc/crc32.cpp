#include "common/crc/crc32.h"

namespace mmo::common::crc {

std::uint32_t crc32(std::string_view data) {
    std::uint32_t crc = 0xFFFFFFFFU;
    for (unsigned char byte : data) {
        crc ^= static_cast<std::uint32_t>(byte);
        for (int i = 0; i < 8; ++i) {
            const std::uint32_t mask = static_cast<std::uint32_t>(-(static_cast<int>(crc & 1U)));
            crc = (crc >> 1U) ^ (0xEDB88320U & mask);
        }
    }
    return ~crc;
}

}  // namespace mmo::common::crc
