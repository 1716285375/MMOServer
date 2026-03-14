#pragma once

#include <cstdint>
#include <string>

#include "common/protocol/payload.h"

namespace mmo::common::storage {

enum class Topic {
    kChatWorld,
    kChatRoom,
    kChatPrivate,
    kMailNotify,
    kBehaviorLog,
};

struct Event {
    Topic topic = Topic::kBehaviorLog;
    std::uint64_t actor_uid = 0;
    std::string key;
    protocol::Payload payload;
};

[[nodiscard]] inline std::string topic_name(Topic topic) {
    switch (topic) {
        case Topic::kChatWorld:
            return "chat.world";
        case Topic::kChatRoom:
            return "chat.room";
        case Topic::kChatPrivate:
            return "chat.private";
        case Topic::kMailNotify:
            return "mail.notify";
        case Topic::kBehaviorLog:
            return "log.behavior";
    }
    return "log.behavior";
}

}  // namespace mmo::common::storage
