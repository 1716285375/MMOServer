#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/mysql_client/mysql_client.h"
#include "common/util/snowflake.h"

namespace mmo::social {

struct GroupInfo {
    std::uint64_t group_id = 0;
    std::uint64_t leader_uid = 0;
    std::vector<std::uint64_t> members;
    std::string mode;
    std::string status = "active";
};

class SocialService {
public:
    SocialService(
        common::util::SnowflakeIdGenerator& group_id_generator,
        common::mysql_client::MySqlClient& mysql);

    bool send_friend_request(std::uint64_t from_uid, std::uint64_t to_uid, std::string& error);
    bool accept_friend_request(std::uint64_t uid, std::uint64_t from_uid, std::string& error);
    [[nodiscard]] std::vector<std::uint64_t> list_friends(std::uint64_t uid) const;
    [[nodiscard]] std::vector<std::uint64_t> pending_requests(std::uint64_t uid) const;

    std::uint64_t create_group(std::uint64_t leader_uid, std::string mode);
    bool invite_to_group(std::uint64_t group_id, std::uint64_t inviter_uid, std::uint64_t target_uid, std::string& error);
    bool accept_group_invite(std::uint64_t group_id, std::uint64_t uid, std::string& error);
    void leave_group(std::uint64_t group_id, std::uint64_t uid);
    [[nodiscard]] std::optional<GroupInfo> get_group(std::uint64_t group_id) const;

private:
    [[nodiscard]] static std::int64_t now_epoch_seconds();

    common::util::SnowflakeIdGenerator& group_id_generator_;
    common::mysql_client::MySqlClient& mysql_;
    mutable std::mutex mutex_;
    std::unordered_map<std::uint64_t, GroupInfo> groups_;
    std::unordered_map<std::uint64_t, std::set<std::uint64_t>> pending_group_invites_;
};

}  // namespace mmo::social
