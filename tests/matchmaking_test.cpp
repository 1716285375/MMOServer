#include <chrono>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <optional>
#include <string>
#include <thread>

#include "common/config/config_manager.h"
#include "common/logger/async_logger.h"
#include "common/mysql_client/mysql_client.h"
#include "common/redis_client/redis_client.h"
#include "common/util/snowflake.h"
#include "matching/match_service.h"
#include "matching/room_service.h"

namespace {

void expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "matchmaking_test failed: " << message << '\n';
        std::exit(1);
    }
}

}  // namespace

int main() {
    const std::string config_path = "/tmp/mmo_matchmaking_test.lua";
    {
        std::ofstream config_file(config_path);
        config_file << "return {\n";
        config_file << "  players_per_room = 2,\n";
        config_file << "  match_interval_ms = 50,\n";
        config_file << "  redis_prefix = \"test:matchmaking:\",\n";
        config_file << "  mysql_database = \"mmo_test_matchmaking\",\n";
        config_file << "  kafka_topic_prefix = \"test.matchmaking.\",\n";
        config_file << "}\n";
    }

    mmo::common::config::ConfigManager config_manager(config_path);
    expect(config_manager.load(), "config should load");
    const auto config = config_manager.match_config();

    mmo::common::redis_client::RedisClient redis(
        config.redis_host,
        static_cast<std::uint16_t>(config.redis_port),
        config.redis_prefix);
    expect(redis.ping(), "redis ping failed");
    redis.clear_namespace();

    mmo::common::mysql_client::MySqlClient mysql(
        config.mysql_host,
        static_cast<std::uint16_t>(config.mysql_port),
        config.mysql_user,
        config.mysql_password,
        config.mysql_database,
        config.mysql_container);
    expect(mysql.ping(), "mysql ping failed: " + mysql.last_error());
    mysql.initialize_schema();
    mysql.clear_data();

    mmo::common::logger::AsyncLogger logger("/tmp/mmo_matchmaking_test.log");
    mmo::common::util::SnowflakeIdGenerator room_ids(2, 1);
    mmo::matching::RoomService room_service(room_ids, mysql, redis, "127.0.0.1:9100");
    mmo::matching::MatchService match_service(config_manager, redis, room_service, logger);

    std::optional<mmo::matching::RoomInfo> matched_room;
    match_service.set_match_success_callback([&matched_room](const mmo::matching::RoomInfo& room) {
        matched_room = room;
    });

    expect(match_service.join(10001, 1200, "1v1"), "player 10001 join failed");
    expect(match_service.join(10002, 1230, "1v1"), "player 10002 join failed");
    expect(match_service.run_round_once(), "match round should produce a room");

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    expect(matched_room.has_value(), "matched room missing");
    expect(matched_room->players.size() == 2, "matched room player count mismatch");
    expect(match_service.pending_count("1v1") == 0, "queue should be empty");

    redis.clear_namespace();
    mysql.clear_data();
    logger.stop();
    return 0;
}
