#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/mysql_client/mysql_client.h"
#include "common/redis_client/redis_client.h"
#include "common/util/snowflake.h"

namespace mmo::matching {

struct RoomInfo {
    std::uint64_t room_id = 0;
    std::string mode;
    std::vector<std::uint64_t> players;
    std::string status = "waiting";
    std::string game_server_addr;
    std::chrono::system_clock::time_point created_at{};
    std::chrono::system_clock::time_point ended_at{};
    std::string result_summary;
};

class RoomService {
public:
    RoomService(
        common::util::SnowflakeIdGenerator& id_generator,
        common::mysql_client::MySqlClient& mysql,
        common::redis_client::RedisClient& redis,
        std::string default_game_server_addr);

    RoomInfo create_room(const std::string& mode, const std::vector<std::uint64_t>& players);
    [[nodiscard]] std::optional<RoomInfo> get_room(std::uint64_t room_id) const;
    [[nodiscard]] std::optional<RoomInfo> room_for_player(std::uint64_t uid) const;
    [[nodiscard]] std::vector<std::uint64_t> members_of(std::uint64_t room_id) const;
    bool set_status(std::uint64_t room_id, std::string status);
    bool end_room(std::uint64_t room_id, std::string result_summary);
    void sweep_stale(std::chrono::minutes timeout);

private:
    [[nodiscard]] static std::string room_key(std::uint64_t room_id);

    common::util::SnowflakeIdGenerator& id_generator_;
    common::mysql_client::MySqlClient& mysql_;
    common::redis_client::RedisClient& redis_;
    std::string default_game_server_addr_;
};

}  // namespace mmo::matching
