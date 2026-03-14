#include "common/util/snowflake.h"

#include <chrono>

namespace mmo::common::util {

SnowflakeIdGenerator::SnowflakeIdGenerator(std::uint16_t node_id, std::uint16_t worker_id)
    : node_id_(node_id & 0x1FU), worker_id_(worker_id & 0x1FU) {}

std::uint64_t SnowflakeIdGenerator::next_id() {
    constexpr std::uint64_t epoch_ms = 1704067200000ULL;  // 2024-01-01 UTC
    const auto now_ms = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());

    const std::uint64_t timestamp_part = (now_ms - epoch_ms) << 22U;
    const std::uint64_t node_part = static_cast<std::uint64_t>(node_id_) << 17U;
    const std::uint64_t worker_part = static_cast<std::uint64_t>(worker_id_) << 12U;
    const std::uint64_t sequence_part = sequence_.fetch_add(1) & 0xFFFU;
    return timestamp_part | node_part | worker_part | sequence_part;
}

}  // namespace mmo::common::util
