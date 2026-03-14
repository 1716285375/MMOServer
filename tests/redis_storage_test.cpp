#include <fstream>
#include <iostream>
#include <string>

#include "common/config/config_manager.h"
#include "common/logger/async_logger.h"
#include "common/mysql_client/mysql_client.h"
#include "common/redis_client/redis_client.h"
#include "common/storage/player_store.h"
#include "common/util/snowflake.h"
#include "gateway/session_manager.h"
#include "gateway/token_auth.h"
#include "matching/match_service.h"
#include "matching/room_service.h"
#include "rank/leaderboard_service.h"

namespace {

void expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "redis_storage_test failed: " << message << '\n';
        std::exit(1);
    }
}

}  // namespace

int main() {
    const std::string config_path = "/tmp/mmo_redis_storage.lua";
    {
        std::ofstream config_file(config_path);
        config_file << "return {\n";
        config_file << "  players_per_room = 2,\n";
        config_file << "  match_interval_ms = 50,\n";
        config_file << "  redis_prefix = \"test:redis_storage:\",\n";
        config_file << "  mysql_database = \"mmo_test_redis_storage\",\n";
        config_file << "  kafka_topic_prefix = \"test.redis_storage.\",\n";
        config_file << "}\n";
    }

    mmo::common::config::ConfigManager config_manager(config_path);
    expect(config_manager.load(), "config load failed");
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

    mmo::gateway::TokenAuthenticator authenticator("redis-storage-secret");
    mmo::gateway::SessionManager session_manager(authenticator, redis, 45);
    const auto token = authenticator.issue(10001);
    const auto login = session_manager.login(10001, token, 1, "127.0.0.1");
    expect(login.success, "session login failed");
    const auto session_hash = redis.hgetall("sess:10001");
    const auto session_uid_iter = session_hash.find("uid");
    expect(session_uid_iter != session_hash.end() && session_uid_iter->second == "10001", "redis session uid mismatch");
    expect(redis.get_string("player:state:10001").value_or("") == "idle", "player state not persisted");

    mmo::common::util::SnowflakeIdGenerator room_ids(3, 1);
    mmo::matching::RoomService room_service(room_ids, mysql, redis, "127.0.0.1:9100");
    mmo::common::logger::AsyncLogger logger("/tmp/mmo_redis_storage.log");
    mmo::matching::MatchService match_service(config_manager, redis, room_service, logger);
    expect(match_service.join(10001, 1200, "1v1"), "match join 10001 failed");
    expect(match_service.join(10002, 1230, "1v1"), "match join 10002 failed");
    expect(redis.zcard("match:pool:1v1") == 2, "redis zset count mismatch");
    expect(match_service.run_round_once(), "match round should succeed");
    const auto room = room_service.room_for_player(10001);
    expect(room.has_value(), "room should be persisted");
    const auto room_hash = redis.hgetall("room:" + std::to_string(room->room_id));
    const auto room_status_iter = room_hash.find("status");
    expect(room_status_iter != room_hash.end() && room_status_iter->second == "waiting", "room status mismatch");

    mmo::common::storage::PlayerStore player_store;
    player_store.upsert({10001, "Player10001", 1000, "bronze"});
    player_store.upsert({10002, "Player10002", 1200, "silver"});
    mmo::rank::LeaderboardService leaderboard(player_store, redis);
    leaderboard.rebuild_from_player_store();
    const auto top = leaderboard.top_n("score", "alltime", 2);
    expect(top.size() == 2, "leaderboard size mismatch");
    expect(top.front().uid == 10002, "leaderboard ordering mismatch");

    redis.clear_namespace();
    mysql.clear_data();
    logger.stop();
    return 0;
}
