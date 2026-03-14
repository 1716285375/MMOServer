#include <chrono>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>

#include "app/mmo_server_app.h"
#include "common/config/config_manager.h"
#include "common/mysql_client/mysql_client.h"
#include "common/redis_client/redis_client.h"

namespace {

void expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "service_flow_test failed: " << message << '\n';
        std::exit(1);
    }
}

template <typename Predicate>
bool wait_until(Predicate&& predicate, int timeout_ms) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return predicate();
}

}  // namespace

int main() {
    const std::string config_path = "/tmp/mmo_service_flow.lua";
    {
        std::ofstream config_file(config_path);
        config_file << "return {\n";
        config_file << "  players_per_room = 2,\n";
        config_file << "  match_interval_ms = 50,\n";
        config_file << "  redis_prefix = \"test:service_flow:\",\n";
        config_file << "  mysql_database = \"mmo_test_service_flow\",\n";
        config_file << "  kafka_topic_prefix = \"test.service_flow.\",\n";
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

    mmo::app::MmoServerApp app(config_path, 0);

    const std::string token_1 = app.issue_token(10001);
    const std::string token_2 = app.issue_token(10002);
    const auto login_1 = app.session_manager().login(10001, token_1, 11, "127.0.0.1");
    const auto login_2 = app.session_manager().login(10002, token_2, 12, "127.0.0.1");
    expect(login_1.success, "login_1 failed");
    expect(login_2.success, "login_2 failed");

    std::string error;
    expect(app.social_service().send_friend_request(10001, 10002, error), "friend request failed: " + error);
    expect(app.social_service().accept_friend_request(10002, 10001, error), "friend accept failed: " + error);
    const auto friends = app.social_service().list_friends(10001);
    expect(friends.size() == 1 && friends.front() == 10002, "friend relation missing");

    const auto msg_id = app.chat_service().send_private(10001, 10002, "hello");
    expect(
        wait_until(
            [&app, msg_id]() {
                const auto inbox = app.chat_service().list_private(10002);
                return !inbox.empty() && inbox.back().msg_id == msg_id;
            },
            6000),
        "private message id mismatch");

    const auto mail_id = app.mail_service().send_mail(10002, mmo::chat::MailType::kFriendNotice, "测试邮件", "hello");
    expect(
        wait_until(
            [&app, mail_id]() {
                const auto mails = app.mail_service().list_mail(10002);
                return !mails.empty() && mails.back().mail_id == mail_id;
            },
            6000),
        "mail id mismatch");

    expect(app.leaderboard_service().update_score(10001, 30), "leaderboard update failed");
    const auto rank = app.leaderboard_service().rank_of(10001);
    expect(rank.has_value(), "self rank missing");

    const auto profile_1 = app.player_store().get(10001);
    const auto profile_2 = app.player_store().get(10002);
    expect(profile_1.has_value(), "profile_1 missing");
    expect(profile_2.has_value(), "profile_2 missing");
    expect(app.match_service().join(10001, profile_1->score, "1v1"), "match join 10001 failed");
    expect(app.match_service().join(10002, profile_2->score, "1v1"), "match join 10002 failed");
    expect(app.match_service().run_round_once(), "match round should succeed");

    const auto room = app.room_service().room_for_player(10001);
    expect(room.has_value(), "room_for_player missing");
    expect(room->players.size() == 2, "room player count mismatch");

    app.stop();
    redis.clear_namespace();
    mysql.clear_data();
    return 0;
}
