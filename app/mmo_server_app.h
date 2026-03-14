#pragma once

#include <cstdint>
#include <string>

#include "chat/chat_service.h"
#include "chat/mail_service.h"
#include "common/config/config_manager.h"
#include "common/kafka_client/kafka_client.h"
#include "common/logger/async_logger.h"
#include "common/mysql_client/mysql_client.h"
#include "common/redis_client/redis_client.h"
#include "common/storage/event_bus.h"
#include "common/storage/player_store.h"
#include "common/util/snowflake.h"
#include "gateway/gateway_server.h"
#include "gateway/router.h"
#include "gateway/session_manager.h"
#include "gateway/token_auth.h"
#include "matching/match_service.h"
#include "matching/room_service.h"
#include "rank/leaderboard_service.h"
#include "social/social_service.h"

namespace mmo::app {

class MmoServerApp {
public:
    MmoServerApp(std::string config_path, std::uint16_t port);
    ~MmoServerApp();

    bool start();
    void stop();

    [[nodiscard]] std::string issue_token(std::uint64_t uid) const;

    [[nodiscard]] gateway::SessionManager& session_manager();
    [[nodiscard]] matching::MatchService& match_service();
    [[nodiscard]] matching::RoomService& room_service();
    [[nodiscard]] social::SocialService& social_service();
    [[nodiscard]] chat::ChatService& chat_service();
    [[nodiscard]] chat::MailService& mail_service();
    [[nodiscard]] rank::LeaderboardService& leaderboard_service();
    [[nodiscard]] common::storage::PlayerStore& player_store();

private:
    [[nodiscard]] common::protocol::Message make_error_response(
        std::uint32_t sequence,
        int code,
        const std::string& message) const;
    [[nodiscard]] bool require_session(
        const common::protocol::Payload& payload,
        std::uint64_t& uid,
        std::string& session_key,
        std::string& error) const;
    void register_routes();
    void seed_players();
    void subscribe_behavior_log();
    void on_presence_change(std::uint64_t uid, bool online);
    void on_match_success(const matching::RoomInfo& room);
    void publish_behavior(std::uint64_t uid, const std::string& action, common::protocol::Payload payload);

    common::logger::AsyncLogger logger_;
    common::config::ConfigManager config_manager_;
    common::storage::PlayerStore player_store_;
    gateway::TokenAuthenticator authenticator_;
    common::mysql_client::MySqlClient mysql_;
    common::redis_client::RedisClient redis_;
    common::kafka_client::KafkaClient kafka_;
    gateway::SessionManager session_manager_;
    common::util::SnowflakeIdGenerator room_id_generator_;
    common::util::SnowflakeIdGenerator group_id_generator_;
    common::util::SnowflakeIdGenerator chat_id_generator_;
    common::util::SnowflakeIdGenerator mail_id_generator_;
    common::storage::EventBus event_bus_;
    matching::RoomService room_service_;
    rank::LeaderboardService leaderboard_service_;
    social::SocialService social_service_;
    chat::MailService mail_service_;
    chat::ChatService chat_service_;
    matching::MatchService match_service_;
    gateway::Router router_;
    gateway::GatewayServer gateway_server_;
    bool started_ = false;
};

}  // namespace mmo::app
