#include "matching/room_service.h"

#include "common/protocol/payload.h"

namespace mmo::matching {

namespace {

std::int64_t to_epoch_seconds(const std::chrono::system_clock::time_point& time_point) {
    return std::chrono::duration_cast<std::chrono::seconds>(time_point.time_since_epoch()).count();
}

std::chrono::system_clock::time_point from_epoch_seconds(std::string_view value) {
    try {
        return std::chrono::system_clock::time_point{std::chrono::seconds(std::stoll(std::string(value)))};
    } catch (...) {
        return {};
    }
}

}  // namespace

RoomService::RoomService(
    common::util::SnowflakeIdGenerator& id_generator,
    common::mysql_client::MySqlClient& mysql,
    common::redis_client::RedisClient& redis,
    std::string default_game_server_addr)
    : id_generator_(id_generator),
      mysql_(mysql),
      redis_(redis),
      default_game_server_addr_(std::move(default_game_server_addr)) {}

RoomInfo RoomService::create_room(const std::string& mode, const std::vector<std::uint64_t>& players) {
    RoomInfo room;
    room.room_id = id_generator_.next_id();
    room.mode = mode;
    room.players = players;
    room.status = "waiting";
    room.game_server_addr = default_game_server_addr_;
    room.created_at = std::chrono::system_clock::now();

    (void)redis_.hset(
        room_key(room.room_id),
        {
            {"room_id", std::to_string(room.room_id)},
            {"mode", room.mode},
            {"players", common::protocol::join_u64_list(players)},
            {"status", room.status},
            {"game_server_addr", room.game_server_addr},
            {"create_time", std::to_string(to_epoch_seconds(room.created_at))},
        });
    (void)redis_.expire(room_key(room.room_id), 1800);
    (void)redis_.sadd("room:index", std::to_string(room.room_id));
    for (std::uint64_t uid : players) {
        (void)redis_.set_string("room:player:" + std::to_string(uid), std::to_string(room.room_id), 1800);
    }
    (void)mysql_.execute(
        "REPLACE INTO t_room_record(room_id, mode, players_json, result_json, status, started_at, ended_at) VALUES(" +
        std::to_string(room.room_id) + ",'" + room.mode + "','" + common::protocol::join_u64_list(players) +
        "','','waiting'," + std::to_string(to_epoch_seconds(room.created_at)) + ",0)");
    return room;
}

std::optional<RoomInfo> RoomService::get_room(std::uint64_t room_id) const {
    const auto values = redis_.hgetall(room_key(room_id));
    if (values.empty()) {
        return std::nullopt;
    }

    RoomInfo room;
    room.room_id = room_id;
    if (const auto iter = values.find("mode"); iter != values.end()) {
        room.mode = iter->second;
    }
    if (const auto iter = values.find("players"); iter != values.end()) {
        room.players = common::protocol::split_u64_list(iter->second);
    }
    if (const auto iter = values.find("status"); iter != values.end()) {
        room.status = iter->second;
    }
    if (const auto iter = values.find("game_server_addr"); iter != values.end()) {
        room.game_server_addr = iter->second;
    }
    if (const auto iter = values.find("create_time"); iter != values.end()) {
        room.created_at = from_epoch_seconds(iter->second);
    }
    if (const auto iter = values.find("ended_at"); iter != values.end()) {
        room.ended_at = from_epoch_seconds(iter->second);
    }
    if (const auto iter = values.find("result_summary"); iter != values.end()) {
        room.result_summary = iter->second;
    }
    return room;
}

std::optional<RoomInfo> RoomService::room_for_player(std::uint64_t uid) const {
    const auto room_id = redis_.get_string("room:player:" + std::to_string(uid));
    if (!room_id.has_value()) {
        return std::nullopt;
    }
    return get_room(static_cast<std::uint64_t>(std::stoull(*room_id)));
}

std::vector<std::uint64_t> RoomService::members_of(std::uint64_t room_id) const {
    const auto room = get_room(room_id);
    if (!room.has_value()) {
        return {};
    }
    return room->players;
}

bool RoomService::set_status(std::uint64_t room_id, std::string status) {
    if (!redis_.exists(room_key(room_id))) {
        return false;
    }
    return redis_.hset(room_key(room_id), "status", status);
}

bool RoomService::end_room(std::uint64_t room_id, std::string result_summary) {
    const auto room = get_room(room_id);
    if (!room.has_value()) {
        return false;
    }
    const auto ended_at = std::chrono::system_clock::now();

    (void)redis_.hset(
        room_key(room_id),
        {
            {"status", "ended"},
            {"result_summary", result_summary},
            {"ended_at", std::to_string(to_epoch_seconds(ended_at))},
        });
    (void)mysql_.execute(
        "UPDATE t_room_record SET status='ended', result_json='" + mysql_.escape(result_summary) + "', ended_at=" +
        std::to_string(to_epoch_seconds(ended_at)) + " WHERE room_id=" + std::to_string(room_id));
    for (std::uint64_t uid : room->players) {
        (void)redis_.del("room:player:" + std::to_string(uid));
    }
    return true;
}

void RoomService::sweep_stale(std::chrono::minutes timeout) {
    const auto now = std::chrono::system_clock::now();
    for (const auto& member : redis_.smembers("room:index")) {
        const auto room_id = static_cast<std::uint64_t>(std::stoull(member));
        const auto room = get_room(room_id);
        if (!room.has_value()) {
            (void)redis_.srem("room:index", member);
            continue;
        }
        if (room->status == "waiting" && now - room->created_at > timeout) {
            for (std::uint64_t uid : room->players) {
                (void)redis_.del("room:player:" + std::to_string(uid));
            }
            (void)redis_.del(room_key(room_id));
            (void)redis_.srem("room:index", member);
        }
    }
}

std::string RoomService::room_key(std::uint64_t room_id) {
    return "room:" + std::to_string(room_id);
}

}  // namespace mmo::matching
