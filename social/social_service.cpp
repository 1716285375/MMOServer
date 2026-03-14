#include "social/social_service.h"

#include <algorithm>
#include <chrono>

namespace mmo::social {

SocialService::SocialService(
    common::util::SnowflakeIdGenerator& group_id_generator,
    common::mysql_client::MySqlClient& mysql)
    : group_id_generator_(group_id_generator), mysql_(mysql) {}

bool SocialService::send_friend_request(std::uint64_t from_uid, std::uint64_t to_uid, std::string& error) {
    if (from_uid == to_uid) {
        error = "cannot add self";
        return false;
    }

    const auto friends = list_friends(from_uid);
    if (std::find(friends.begin(), friends.end(), to_uid) != friends.end()) {
        error = "already friends";
        return false;
    }

    const auto now = now_epoch_seconds();
    const auto sql_a =
        "REPLACE INTO t_friend(uid, friend_uid, status, initiator_uid, created_at, updated_at) VALUES(" +
        std::to_string(from_uid) + "," + std::to_string(to_uid) + ",0," + std::to_string(from_uid) + "," +
        std::to_string(now) + "," + std::to_string(now) + ")";
    const auto sql_b =
        "REPLACE INTO t_friend(uid, friend_uid, status, initiator_uid, created_at, updated_at) VALUES(" +
        std::to_string(to_uid) + "," + std::to_string(from_uid) + ",0," + std::to_string(from_uid) + "," +
        std::to_string(now) + "," + std::to_string(now) + ")";
    return mysql_.execute(sql_a) && mysql_.execute(sql_b);
}

bool SocialService::accept_friend_request(std::uint64_t uid, std::uint64_t from_uid, std::string& error) {
    const auto pending = pending_requests(uid);
    if (std::find(pending.begin(), pending.end(), from_uid) == pending.end()) {
        error = "friend request not found";
        return false;
    }

    const auto now = now_epoch_seconds();
    const auto sql_a =
        "UPDATE t_friend SET status=1, updated_at=" + std::to_string(now) + " WHERE uid=" + std::to_string(uid) +
        " AND friend_uid=" + std::to_string(from_uid) + " AND initiator_uid=" + std::to_string(from_uid);
    const auto sql_b =
        "UPDATE t_friend SET status=1, updated_at=" + std::to_string(now) + " WHERE uid=" + std::to_string(from_uid) +
        " AND friend_uid=" + std::to_string(uid) + " AND initiator_uid=" + std::to_string(from_uid);
    return mysql_.execute(sql_a) && mysql_.execute(sql_b);
}

std::vector<std::uint64_t> SocialService::list_friends(std::uint64_t uid) const {
    std::vector<std::uint64_t> result;
    const auto query = mysql_.query(
        "SELECT friend_uid FROM t_friend WHERE uid=" + std::to_string(uid) + " AND status=1 ORDER BY friend_uid");
    for (const auto& row : query.rows) {
        if (!row.empty()) {
            result.push_back(static_cast<std::uint64_t>(std::stoull(row[0])));
        }
    }
    return result;
}

std::vector<std::uint64_t> SocialService::pending_requests(std::uint64_t uid) const {
    std::vector<std::uint64_t> result;
    const auto query = mysql_.query(
        "SELECT friend_uid FROM t_friend WHERE uid=" + std::to_string(uid) + " AND status=0 AND initiator_uid!=uid");
    for (const auto& row : query.rows) {
        if (!row.empty()) {
            result.push_back(static_cast<std::uint64_t>(std::stoull(row[0])));
        }
    }
    return result;
}

std::uint64_t SocialService::create_group(std::uint64_t leader_uid, std::string mode) {
    GroupInfo group;
    group.group_id = group_id_generator_.next_id();
    group.leader_uid = leader_uid;
    group.members.push_back(leader_uid);
    group.mode = std::move(mode);

    std::lock_guard<std::mutex> lock(mutex_);
    groups_[group.group_id] = group;
    return group.group_id;
}

bool SocialService::invite_to_group(
    std::uint64_t group_id,
    std::uint64_t inviter_uid,
    std::uint64_t target_uid,
    std::string& error) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = groups_.find(group_id);
    if (iter == groups_.end()) {
        error = "group not found";
        return false;
    }
    if (iter->second.leader_uid != inviter_uid) {
        error = "only leader can invite";
        return false;
    }
    pending_group_invites_[group_id].insert(target_uid);
    return true;
}

bool SocialService::accept_group_invite(std::uint64_t group_id, std::uint64_t uid, std::string& error) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto invite_iter = pending_group_invites_.find(group_id);
    if (invite_iter == pending_group_invites_.end() || invite_iter->second.count(uid) == 0U) {
        error = "group invite not found";
        return false;
    }

    auto group_iter = groups_.find(group_id);
    if (group_iter == groups_.end()) {
        error = "group not found";
        return false;
    }

    invite_iter->second.erase(uid);
    if (std::find(group_iter->second.members.begin(), group_iter->second.members.end(), uid) ==
        group_iter->second.members.end()) {
        group_iter->second.members.push_back(uid);
    }
    return true;
}

void SocialService::leave_group(std::uint64_t group_id, std::uint64_t uid) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = groups_.find(group_id);
    if (iter == groups_.end()) {
        return;
    }
    auto& members = iter->second.members;
    members.erase(std::remove(members.begin(), members.end(), uid), members.end());
    if (members.empty()) {
        groups_.erase(iter);
        pending_group_invites_.erase(group_id);
        return;
    }
    if (iter->second.leader_uid == uid) {
        iter->second.leader_uid = members.front();
    }
}

std::optional<GroupInfo> SocialService::get_group(std::uint64_t group_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = groups_.find(group_id);
    if (iter == groups_.end()) {
        return std::nullopt;
    }
    return iter->second;
}

std::int64_t SocialService::now_epoch_seconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace mmo::social
