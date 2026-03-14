#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include "common/mysql_client/mysql_client.h"
#include "common/storage/event_bus.h"
#include "common/util/snowflake.h"

namespace mmo::chat {

enum class MailType {
    kSystemReward = 1,
    kMatchSettlement = 2,
    kFriendNotice = 3,
};

enum class MailStatus {
    kUnread = 0,
    kRead = 1,
    kClaimed = 2,
};

struct Mail {
    std::uint64_t mail_id = 0;
    std::uint64_t to_uid = 0;
    MailType type = MailType::kSystemReward;
    std::string title;
    std::string content;
    MailStatus status = MailStatus::kUnread;
    std::chrono::system_clock::time_point expire_at{};
    std::chrono::system_clock::time_point created_at{};
};

class MailService {
public:
    MailService(
        common::storage::EventBus& event_bus,
        common::util::SnowflakeIdGenerator& mail_id_generator,
        common::mysql_client::MySqlClient& mysql);

    [[nodiscard]] std::uint64_t send_mail(
        std::uint64_t to_uid,
        MailType type,
        std::string title,
        std::string content,
        std::chrono::hours ttl = std::chrono::hours(24 * 7));
    void batch_send(
        const std::vector<std::uint64_t>& recipients,
        MailType type,
        const std::string& title,
        const std::string& content);

    [[nodiscard]] std::vector<Mail> list_mail(std::uint64_t uid) const;
    bool mark_read(std::uint64_t mail_id);

private:
    void persist_mail(const common::storage::Event& event);

    common::storage::EventBus& event_bus_;
    common::util::SnowflakeIdGenerator& mail_id_generator_;
    common::mysql_client::MySqlClient& mysql_;
};

[[nodiscard]] std::string to_string(MailStatus status);

}  // namespace mmo::chat
