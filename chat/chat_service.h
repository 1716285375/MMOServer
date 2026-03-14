#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include "common/mysql_client/mysql_client.h"
#include "common/redis_client/redis_client.h"
#include "common/storage/event_bus.h"
#include "common/util/snowflake.h"

namespace mmo::chat {

enum class ChatChannel {
    kWorld,
    kRoom,
    kPrivate,
};

struct ChatMessage {
    std::uint64_t msg_id = 0;
    ChatChannel channel = ChatChannel::kWorld;
    std::uint64_t from_uid = 0;
    std::uint64_t to_uid = 0;
    std::uint64_t room_id = 0;
    std::string content;
    std::chrono::system_clock::time_point created_at{};
};

class ChatService {
public:
    ChatService(
        common::storage::EventBus& event_bus,
        common::util::SnowflakeIdGenerator& message_id_generator,
        common::mysql_client::MySqlClient& mysql,
        common::redis_client::RedisClient& redis);

    [[nodiscard]] std::uint64_t send_world(std::uint64_t from_uid, std::string content);
    [[nodiscard]] std::uint64_t send_room(std::uint64_t from_uid, std::uint64_t room_id, std::string content);
    [[nodiscard]] std::uint64_t send_private(std::uint64_t from_uid, std::uint64_t to_uid, std::string content);

    [[nodiscard]] std::vector<ChatMessage> list_world(std::size_t limit = 100) const;
    [[nodiscard]] std::vector<ChatMessage> list_room(std::uint64_t room_id, std::size_t limit = 100) const;
    [[nodiscard]] std::vector<ChatMessage> list_private(std::uint64_t uid, std::size_t limit = 100) const;

private:
    void persist_event(const common::storage::Event& event);
    [[nodiscard]] static std::string channel_name(ChatChannel channel);

    common::storage::EventBus& event_bus_;
    common::util::SnowflakeIdGenerator& message_id_generator_;
    common::mysql_client::MySqlClient& mysql_;
    common::redis_client::RedisClient& redis_;
};

[[nodiscard]] std::string to_string(ChatChannel channel);

}  // namespace mmo::chat
