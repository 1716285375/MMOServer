#include "app/mmo_server_app.h"

#include <chrono>
#include <sstream>
#include <stdexcept>

#include "common/protocol/message.h"
#include "common/protocol/payload.h"

namespace mmo::app {

namespace {

using common::protocol::CommandId;
using common::protocol::Message;
using common::protocol::Payload;

std::string join_rank_entries(const std::vector<rank::RankEntry>& entries) {
    std::ostringstream stream;
    for (std::size_t i = 0; i < entries.size(); ++i) {
        if (i != 0) {
            stream << '|';
        }
        stream << entries[i].uid << ':' << entries[i].score << ':' << entries[i].rank;
    }
    return stream.str();
}

std::string join_mails(const std::vector<chat::Mail>& mails) {
    std::ostringstream stream;
    for (std::size_t i = 0; i < mails.size(); ++i) {
        if (i != 0) {
            stream << '|';
        }
        stream << mails[i].mail_id << ':' << mails[i].title << ':' << static_cast<int>(mails[i].status);
    }
    return stream.str();
}

}  // namespace

MmoServerApp::MmoServerApp(std::string config_path, std::uint16_t port)
    : logger_("logs/mmo_server.log"),
      config_manager_(std::move(config_path)),
      authenticator_("mmo-server-secret"),
      mysql_(
          config_manager_.match_config().mysql_host,
          static_cast<std::uint16_t>(config_manager_.match_config().mysql_port),
          config_manager_.match_config().mysql_user,
          config_manager_.match_config().mysql_password,
          config_manager_.match_config().mysql_database,
          config_manager_.match_config().mysql_container),
      redis_(
          config_manager_.match_config().redis_host,
          static_cast<std::uint16_t>(config_manager_.match_config().redis_port),
          config_manager_.match_config().redis_prefix),
      kafka_(
          config_manager_.match_config().kafka_bootstrap_servers,
          config_manager_.match_config().kafka_container,
          config_manager_.match_config().kafka_topic_prefix),
      session_manager_(authenticator_, redis_, 45),
      room_id_generator_(1, 1),
      group_id_generator_(1, 2),
      chat_id_generator_(1, 3),
      mail_id_generator_(1, 4),
      event_bus_(kafka_),
      room_service_(room_id_generator_, mysql_, redis_, config_manager_.match_config().game_server_addr),
      leaderboard_service_(player_store_, redis_),
      social_service_(group_id_generator_, mysql_),
      mail_service_(event_bus_, mail_id_generator_, mysql_),
      chat_service_(event_bus_, chat_id_generator_, mysql_, redis_),
      match_service_(config_manager_, redis_, room_service_, logger_),
      gateway_server_(port, 10, logger_, router_, session_manager_) {
    (void)config_manager_.load();
    if (!mysql_.ping()) {
        throw std::runtime_error("failed to connect to mysql");
    }
    mysql_.initialize_schema();
    if (!redis_.ping()) {
        throw std::runtime_error("failed to connect to redis");
    }
    if (!kafka_.ping()) {
        throw std::runtime_error("failed to connect to kafka");
    }
    if (!kafka_.initialize_topics()) {
        throw std::runtime_error("failed to initialize kafka topics");
    }
    seed_players();
    subscribe_behavior_log();
    session_manager_.set_presence_callback([this](std::uint64_t uid, bool online) {
        on_presence_change(uid, online);
    });
    match_service_.set_match_success_callback([this](const matching::RoomInfo& room) {
        on_match_success(room);
    });
    register_routes();
}

MmoServerApp::~MmoServerApp() {
    stop();
}

bool MmoServerApp::start() {
    if (started_) {
        return true;
    }
    if (!gateway_server_.start()) {
        return false;
    }
    match_service_.start();
    started_ = true;
    logger_.log(common::logger::LogLevel::kInfo, "app", {}, "MMO server started");
    return true;
}

void MmoServerApp::stop() {
    match_service_.stop();
    gateway_server_.stop();
    event_bus_.stop();
    if (started_) {
        logger_.log(common::logger::LogLevel::kInfo, "app", {}, "MMO server stopped");
    }
    started_ = false;
}

std::string MmoServerApp::issue_token(std::uint64_t uid) const {
    return authenticator_.issue(uid);
}

gateway::SessionManager& MmoServerApp::session_manager() {
    return session_manager_;
}

matching::MatchService& MmoServerApp::match_service() {
    return match_service_;
}

matching::RoomService& MmoServerApp::room_service() {
    return room_service_;
}

social::SocialService& MmoServerApp::social_service() {
    return social_service_;
}

chat::ChatService& MmoServerApp::chat_service() {
    return chat_service_;
}

chat::MailService& MmoServerApp::mail_service() {
    return mail_service_;
}

rank::LeaderboardService& MmoServerApp::leaderboard_service() {
    return leaderboard_service_;
}

common::storage::PlayerStore& MmoServerApp::player_store() {
    return player_store_;
}

common::protocol::Message MmoServerApp::make_error_response(
    std::uint32_t sequence,
    int code,
    const std::string& message) const {
    return common::protocol::make_message(
        CommandId::kErrorResp,
        sequence,
        common::protocol::serialize_payload({
            {"code", std::to_string(code)},
            {"message", message},
        }));
}

bool MmoServerApp::require_session(
    const common::protocol::Payload& payload,
    std::uint64_t& uid,
    std::string& session_key,
    std::string& error) const {
    const auto uid_value = common::protocol::get_u64(payload, "uid");
    const auto key_value = common::protocol::get_string(payload, "session_key");
    if (!uid_value.has_value() || !key_value.has_value()) {
        error = "missing uid or session_key";
        return false;
    }
    if (!session_manager_.authenticate(*uid_value, *key_value)) {
        error = "session invalid";
        return false;
    }
    uid = *uid_value;
    session_key = *key_value;
    return true;
}

void MmoServerApp::register_routes() {
    router_.register_handler(CommandId::kLoginReq, [this](const gateway::ConnectionContext& context, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        const auto uid = common::protocol::get_u64(payload, "uid");
        const auto token = common::protocol::get_string(payload, "token");
        if (!uid.has_value() || !token.has_value()) {
            return std::vector<Message>{make_error_response(request.header.sequence, 400, "missing uid/token")};
        }

        if (!player_store_.get(*uid).has_value()) {
            player_store_.upsert({*uid, "Player" + std::to_string(*uid), 1000, "bronze"});
            leaderboard_service_.rebuild_from_player_store();
        }

        const auto result = session_manager_.login(*uid, *token, context.connection_id, context.ip);
        if (!result.success) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, result.error)};
        }
        if (result.kicked_connection_id.has_value()) {
            gateway_server_.close_connection(*result.kicked_connection_id, "duplicate login");
        }

        const auto profile = player_store_.get(*uid);
        publish_behavior(*uid, "login", {{"ip", context.ip}});
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kLoginResp,
                request.header.sequence,
                common::protocol::serialize_payload({
                    {"uid", std::to_string(*uid)},
                    {"session_key", result.session_key},
                    {"score", std::to_string(profile->score)},
                    {"rank_tier", profile->rank_tier},
                }))
        };
    });

    router_.register_handler(CommandId::kHeartbeatReq, [this](const gateway::ConnectionContext& context, const Message& request) {
        if (!context.uid.has_value()) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, "not logged in")};
        }
        session_manager_.refresh_heartbeat(context.connection_id);
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kHeartbeatResp,
                request.header.sequence,
                common::protocol::serialize_payload({{"ok", "1"}}))
        };
    });

    router_.register_handler(CommandId::kMatchJoinReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        std::uint64_t uid = 0;
        std::string session_key;
        std::string error;
        if (!require_session(payload, uid, session_key, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, error)};
        }
        const auto profile = player_store_.get(uid);
        if (!profile.has_value()) {
            return std::vector<Message>{make_error_response(request.header.sequence, 404, "player not found")};
        }
        const std::string mode =
            common::protocol::get_string(payload, "mode").value_or(config_manager_.match_config().default_mode);
        if (!match_service_.join(uid, profile->score, mode)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 409, "already matching")};
        }
        session_manager_.set_player_state(uid, gateway::PlayerState::kMatching);
        publish_behavior(uid, "match_join", {{"mode", mode}});
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kMatchJoinResp,
                request.header.sequence,
                common::protocol::serialize_payload({{"accepted", "1"}, {"mode", mode}}))
        };
    });

    router_.register_handler(CommandId::kMatchCancelReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        std::uint64_t uid = 0;
        std::string session_key;
        std::string error;
        if (!require_session(payload, uid, session_key, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, error)};
        }
        if (!match_service_.cancel(uid)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 404, "not in matching queue")};
        }
        session_manager_.set_player_state(uid, gateway::PlayerState::kIdle);
        publish_behavior(uid, "match_cancel", {});
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kMatchCancelResp,
                request.header.sequence,
                common::protocol::serialize_payload({{"cancelled", "1"}}))
        };
    });

    router_.register_handler(CommandId::kFriendApplyReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        std::uint64_t uid = 0;
        std::string session_key;
        std::string error;
        if (!require_session(payload, uid, session_key, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, error)};
        }
        const auto target_uid = common::protocol::get_u64(payload, "target_uid");
        if (!target_uid.has_value()) {
            return std::vector<Message>{make_error_response(request.header.sequence, 400, "missing target_uid")};
        }
        if (!social_service_.send_friend_request(uid, *target_uid, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 409, error)};
        }
        (void)mail_service_.send_mail(
            *target_uid,
            chat::MailType::kFriendNotice,
            "好友申请",
            "from_uid=" + std::to_string(uid));
        publish_behavior(uid, "friend_apply", {{"target_uid", std::to_string(*target_uid)}});
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kFriendApplyResp,
                request.header.sequence,
                common::protocol::serialize_payload({{"applied", "1"}}))
        };
    });

    router_.register_handler(CommandId::kFriendAcceptReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        std::uint64_t uid = 0;
        std::string session_key;
        std::string error;
        if (!require_session(payload, uid, session_key, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, error)};
        }
        const auto from_uid = common::protocol::get_u64(payload, "from_uid");
        if (!from_uid.has_value()) {
            return std::vector<Message>{make_error_response(request.header.sequence, 400, "missing from_uid")};
        }
        if (!social_service_.accept_friend_request(uid, *from_uid, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 404, error)};
        }
        publish_behavior(uid, "friend_accept", {{"from_uid", std::to_string(*from_uid)}});
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kFriendAcceptResp,
                request.header.sequence,
                common::protocol::serialize_payload({{"accepted", "1"}}))
        };
    });

    router_.register_handler(CommandId::kFriendListReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        std::uint64_t uid = 0;
        std::string session_key;
        std::string error;
        if (!require_session(payload, uid, session_key, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, error)};
        }

        const auto friends = social_service_.list_friends(uid);
        std::vector<std::uint64_t> online_friends;
        for (std::uint64_t friend_uid : friends) {
            if (session_manager_.find_by_uid(friend_uid).has_value()) {
                online_friends.push_back(friend_uid);
            }
        }

        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kFriendListResp,
                request.header.sequence,
                common::protocol::serialize_payload({
                    {"friends", common::protocol::join_u64_list(friends)},
                    {"online", common::protocol::join_u64_list(online_friends)},
                }))
        };
    });

    router_.register_handler(CommandId::kChatSendReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        std::uint64_t uid = 0;
        std::string session_key;
        std::string error;
        if (!require_session(payload, uid, session_key, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, error)};
        }

        const auto channel = common::protocol::get_string(payload, "channel").value_or("world");
        const auto content = common::protocol::get_string(payload, "content").value_or("");
        std::uint64_t msg_id = 0;

        if (channel == "world") {
            msg_id = chat_service_.send_world(uid, content);
            gateway_server_.broadcast(common::protocol::make_message(
                CommandId::kChatPush,
                0,
                common::protocol::serialize_payload({
                    {"channel", "world"},
                    {"from_uid", std::to_string(uid)},
                    {"msg_id", std::to_string(msg_id)},
                    {"content", content},
                })));
        } else if (channel == "private") {
            const auto to_uid = common::protocol::get_u64(payload, "to_uid");
            if (!to_uid.has_value()) {
                return std::vector<Message>{make_error_response(request.header.sequence, 400, "missing to_uid")};
            }
            msg_id = chat_service_.send_private(uid, *to_uid, content);
            (void)gateway_server_.send_to_uid(
                *to_uid,
                common::protocol::make_message(
                    CommandId::kChatPush,
                    0,
                    common::protocol::serialize_payload({
                        {"channel", "private"},
                        {"from_uid", std::to_string(uid)},
                        {"msg_id", std::to_string(msg_id)},
                        {"content", content},
                    })));
        } else if (channel == "room") {
            const auto room_id = common::protocol::get_u64(payload, "room_id");
            if (!room_id.has_value()) {
                return std::vector<Message>{make_error_response(request.header.sequence, 400, "missing room_id")};
            }
            const auto room = room_service_.get_room(*room_id);
            if (!room.has_value()) {
                return std::vector<Message>{make_error_response(request.header.sequence, 404, "room not found")};
            }
            msg_id = chat_service_.send_room(uid, *room_id, content);
            for (std::uint64_t member_uid : room->players) {
                (void)gateway_server_.send_to_uid(
                    member_uid,
                    common::protocol::make_message(
                        CommandId::kChatPush,
                        0,
                        common::protocol::serialize_payload({
                            {"channel", "room"},
                            {"room_id", std::to_string(*room_id)},
                            {"from_uid", std::to_string(uid)},
                            {"msg_id", std::to_string(msg_id)},
                            {"content", content},
                        })));
            }
        } else {
            return std::vector<Message>{make_error_response(request.header.sequence, 400, "invalid channel")};
        }

        publish_behavior(uid, "chat_send", {{"channel", channel}});
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kChatSendResp,
                request.header.sequence,
                common::protocol::serialize_payload({{"ok", "1"}, {"msg_id", std::to_string(msg_id)}}))
        };
    });

    router_.register_handler(CommandId::kMailListReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        std::uint64_t uid = 0;
        std::string session_key;
        std::string error;
        if (!require_session(payload, uid, session_key, error)) {
            return std::vector<Message>{make_error_response(request.header.sequence, 401, error)};
        }
        const auto mails = mail_service_.list_mail(uid);
        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kMailListResp,
                request.header.sequence,
                common::protocol::serialize_payload({
                    {"count", std::to_string(mails.size())},
                    {"items", join_mails(mails)},
                }))
        };
    });

    router_.register_handler(CommandId::kRankTopReq, [this](const gateway::ConnectionContext&, const Message& request) {
        const auto payload = common::protocol::parse_payload(request.body);
        const std::size_t limit = static_cast<std::size_t>(common::protocol::get_int(payload, "limit").value_or(10));
        const auto top_entries = leaderboard_service_.top_n("score", "alltime", limit);
        Payload response_payload{
            {"items", join_rank_entries(top_entries)},
            {"count", std::to_string(top_entries.size())},
        };

        const auto uid = common::protocol::get_u64(payload, "uid");
        if (uid.has_value()) {
            const auto self_rank = leaderboard_service_.rank_of(*uid);
            if (self_rank.has_value()) {
                response_payload["self"] = join_rank_entries({*self_rank});
            }
        }

        return std::vector<Message>{
            common::protocol::make_message(
                CommandId::kRankTopResp,
                request.header.sequence,
                common::protocol::serialize_payload(response_payload))
        };
    });
}

void MmoServerApp::seed_players() {
    for (std::uint64_t uid = 10001; uid <= 10008; ++uid) {
        player_store_.upsert({
            uid,
            "Player" + std::to_string(uid),
            1000 + static_cast<int>((uid - 10001) * 45),
            uid % 2 == 0 ? "silver" : "bronze",
        });
    }
    leaderboard_service_.rebuild_from_player_store();
}

void MmoServerApp::subscribe_behavior_log() {
    event_bus_.subscribe(common::storage::Topic::kBehaviorLog, [this](const common::storage::Event& event) {
        std::ostringstream stream;
        stream << event.key;
        if (!event.payload.empty()) {
            stream << " {";
            bool first = true;
            for (const auto& [key, value] : event.payload) {
                if (!first) {
                    stream << ", ";
                }
                first = false;
                stream << key << '=' << value;
            }
            stream << '}';
        }
        common::logger::LogContext context;
        if (event.actor_uid != 0) {
            context.uid = event.actor_uid;
        }
        logger_.log(common::logger::LogLevel::kInfo, "behavior", context, stream.str());
    });
}

void MmoServerApp::on_presence_change(std::uint64_t uid, bool online) {
    const auto friends = social_service_.list_friends(uid);
    for (std::uint64_t friend_uid : friends) {
        (void)gateway_server_.send_to_uid(
            friend_uid,
            common::protocol::make_message(
                CommandId::kFriendStatusPush,
                0,
                common::protocol::serialize_payload({
                    {"uid", std::to_string(uid)},
                    {"online", online ? "1" : "0"},
                })));
    }
}

void MmoServerApp::on_match_success(const matching::RoomInfo& room) {
    for (std::uint64_t uid : room.players) {
        session_manager_.set_player_state(uid, gateway::PlayerState::kInRoom);
        (void)gateway_server_.send_to_uid(
            uid,
            common::protocol::make_message(
                CommandId::kMatchSuccessPush,
                0,
                common::protocol::serialize_payload({
                    {"room_id", std::to_string(room.room_id)},
                    {"mode", room.mode},
                    {"players", common::protocol::join_u64_list(room.players)},
                    {"game_server_addr", room.game_server_addr},
                })));
    }
}

void MmoServerApp::publish_behavior(std::uint64_t uid, const std::string& action, common::protocol::Payload payload) {
    event_bus_.publish({common::storage::Topic::kBehaviorLog, uid, action, std::move(payload)});
}

}  // namespace mmo::app
