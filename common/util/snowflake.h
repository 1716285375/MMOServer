#pragma once

#include <atomic>
#include <cstdint>

namespace mmo::common::util {

class SnowflakeIdGenerator {
public:
    SnowflakeIdGenerator(std::uint16_t node_id, std::uint16_t worker_id);
    [[nodiscard]] std::uint64_t next_id();

private:
    const std::uint16_t node_id_;
    const std::uint16_t worker_id_;
    std::atomic<std::uint64_t> sequence_{0};
};

}  // namespace mmo::common::util
