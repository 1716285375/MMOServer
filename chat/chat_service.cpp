#include "chat/chat_service.h"

#include <algorithm>
#include <chrono>

#include "common/protocol/payload.h"

namespace mmo::chat {

namespace {

std::vector<ChatMessage> tail_copy(std::vector<ChatMessage> messages, std::size_t limit) {
    if (messages.size() <= limit) {
        return messages;
    }
    return std::vector<ChatMessage>(messages.end() - static_cast<std::ptrdiff_t>(limit), messages.end());
}

ChatChannel parse_channel(const std::string& value) {
    if (value == "room") {
        return ChatChannel::kRoom;
    }
    if (value == "private") {
        return ChatChannel::kPrivate;
    }
    return ChatChannel::kWorld;
}

ChatMessage parse_message(
    const common::protocol::Payload& payload,
    ChatChannel fallback_channel,
    std::int64_t fallback_created_at_seconds = 0) {
    ChatMessage message;
    message.msg_id = common::protocol::get_u64(payload, "msg_id").value_or(0);
    message.channel =
        parse_channel(common::protocol::get_string(payload, "channel").value_or(to_string(fallback_channel)));
    message.from_uid = common::protocol::get_u64(payload, "from_uid").value_or(0);
    message.to_uid = common::protocol::get_u64(payload, "to_uid").value_or(0);
    message.room_id = common::protocol::get_u64(payload, "room_id").value_or(0);
    message.content = common::protocol::get_string(payload, "content").value_or("");
    const auto created_at_seconds = common::protocol::get_u64(payload, "created_at")
                                        .value_or(static_cast<std::uint64_t>(std::max<std::int64_t>(
                                            fallback_created_at_seconds,
                                            0)));
    message.created_at = std::chrono::system_clock::time_point{std::chrono::seconds(created_at_seconds)};
    return message;
}

}  // namespace

ChatService::ChatService(
    common::storage::EventBus& event_bus,
    common::util::SnowflakeIdGenerator& message_id_generator,
    common::mysql_client::MySqlClient& mysql,
    common::redis_client::RedisClient& redis)
    : event_bus_(event_bus), message_id_generator_(message_id_generator), mysql_(mysql), redis_(redis) {
    event_bus_.subscribe(common::storage::Topic::kChatWorld, [this](const common::storage::Event& event) {
        persist_event(event);
    });
    event_bus_.subscribe(common::storage::Topic::kChatRoom, [this](const common::storage::Event& event) {
        persist_event(event);
    });
    event_bus_.subscribe(common::storage::Topic::kChatPrivate, [this](const common::storage::Event& event) {
        persist_event(event);
    });
}

std::uint64_t ChatService::send_world(std::uint64_t from_uid, std::string content) {
    const std::uint64_t message_id = message_id_generator_.next_id();
    event_bus_.publish({
        common::storage::Topic::kChatWorld,
        from_uid,
        "chat.world",
        {
            {"msg_id", std::to_string(message_id)},
            {"channel", "world"},
            {"from_uid", std::to_string(from_uid)},
            {"content", std::move(content)},
        },
    });
    return message_id;
}

std::uint64_t ChatService::send_room(std::uint64_t from_uid, std::uint64_t room_id, std::string content) {
    const std::uint64_t message_id = message_id_generator_.next_id();
    event_bus_.publish({
        common::storage::Topic::kChatRoom,
        from_uid,
        "chat.room",
        {
            {"msg_id", std::to_string(message_id)},
            {"channel", "room"},
            {"from_uid", std::to_string(from_uid)},
            {"room_id", std::to_string(room_id)},
            {"content", std::move(content)},
        },
    });
    return message_id;
}

std::uint64_t ChatService::send_private(std::uint64_t from_uid, std::uint64_t to_uid, std::string content) {
    const std::uint64_t message_id = message_id_generator_.next_id();
    event_bus_.publish({
        common::storage::Topic::kChatPrivate,
        from_uid,
        "chat.private",
        {
            {"msg_id", std::to_string(message_id)},
            {"channel", "private"},
            {"from_uid", std::to_string(from_uid)},
            {"to_uid", std::to_string(to_uid)},
            {"content", std::move(content)},
        },
    });
    return message_id;
}

std::vector<ChatMessage> ChatService::list_world(std::size_t limit) const {
    std::vector<ChatMessage> messages;
    const auto query = mysql_.query(
        "SELECT msg_id, from_uid, content, created_at FROM t_chat_world ORDER BY created_at DESC LIMIT " +
        std::to_string(limit));
    for (const auto& row : query.rows) {
        if (row.size() < 4) {
            continue;
        }
        const common::protocol::Payload payload{
            {"msg_id", row[0]},
            {"channel", "world"},
            {"from_uid", row[1]},
            {"content", row[2]},
            {"created_at", row[3]},
        };
        messages.push_back(parse_message(payload, ChatChannel::kWorld));
    }
    std::reverse(messages.begin(), messages.end());
    return messages;
}

std::vector<ChatMessage> ChatService::list_room(std::uint64_t room_id, std::size_t limit) const {
    std::vector<ChatMessage> messages;
    for (const auto& value : redis_.lrange("chat:room:" + std::to_string(room_id), 0, -1)) {
        messages.push_back(parse_message(common::protocol::parse_payload(value), ChatChannel::kRoom));
    }
    return tail_copy(std::move(messages), limit);
}

std::vector<ChatMessage> ChatService::list_private(std::uint64_t uid, std::size_t limit) const {
    std::vector<ChatMessage> messages;
    const auto query = mysql_.query(
        "SELECT msg_id, from_uid, to_uid, content, created_at FROM t_chat_private WHERE to_uid=" +
        std::to_string(uid) + " ORDER BY created_at DESC LIMIT " + std::to_string(limit));
    for (const auto& row : query.rows) {
        if (row.size() < 5) {
            continue;
        }
        const common::protocol::Payload payload{
            {"msg_id", row[0]},
            {"channel", "private"},
            {"from_uid", row[1]},
            {"to_uid", row[2]},
            {"content", row[3]},
            {"created_at", row[4]},
        };
        messages.push_back(parse_message(payload, ChatChannel::kPrivate));
    }
    std::reverse(messages.begin(), messages.end());
    return messages;
}

void ChatService::persist_event(const common::storage::Event& event) {
    ChatMessage message = parse_message(event.payload, ChatChannel::kWorld);
    const auto created_at_seconds =
        std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    message.created_at = std::chrono::system_clock::time_point{std::chrono::seconds(created_at_seconds)};
    switch (message.channel) {
        case ChatChannel::kWorld:
            (void)mysql_.execute(
                "INSERT INTO t_chat_world(msg_id, from_uid, content, created_at) VALUES(" +
                std::to_string(message.msg_id) + "," + std::to_string(message.from_uid) + ",'" +
                mysql_.escape(message.content) + "'," + std::to_string(created_at_seconds) + ")");
            return;
        case ChatChannel::kRoom:
            (void)redis_.rpush(
                "chat:room:" + std::to_string(message.room_id),
                common::protocol::serialize_payload({
                    {"msg_id", std::to_string(message.msg_id)},
                    {"channel", "room"},
                    {"from_uid", std::to_string(message.from_uid)},
                    {"room_id", std::to_string(message.room_id)},
                    {"content", message.content},
                    {"created_at", std::to_string(created_at_seconds)},
                }));
            (void)redis_.ltrim("chat:room:" + std::to_string(message.room_id), -100, -1);
            return;
        case ChatChannel::kPrivate:
            (void)mysql_.execute(
                "INSERT INTO t_chat_private(msg_id, from_uid, to_uid, content, created_at) VALUES(" +
                std::to_string(message.msg_id) + "," + std::to_string(message.from_uid) + "," +
                std::to_string(message.to_uid) + ",'" + mysql_.escape(message.content) + "'," +
                std::to_string(created_at_seconds) + ")");
            return;
    }
}

std::string ChatService::channel_name(ChatChannel channel) {
    return to_string(channel);
}

std::string to_string(ChatChannel channel) {
    switch (channel) {
        case ChatChannel::kWorld:
            return "world";
        case ChatChannel::kRoom:
            return "room";
        case ChatChannel::kPrivate:
            return "private";
    }
    return "world";
}

}  // namespace mmo::chat
