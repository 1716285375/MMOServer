#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/redis_client/redis_client.h"
#include "gateway/token_auth.h"

namespace mmo::gateway {

enum class PlayerState {
    kIdle,
    kMatching,
    kInRoom,
    kInGame,
};

struct SessionInfo {
    std::uint64_t uid = 0;
    int connection_id = -1;
    std::string ip;
    std::string session_key;
    std::chrono::steady_clock::time_point login_at;
    std::chrono::steady_clock::time_point last_heartbeat;
    PlayerState state = PlayerState::kIdle;
};

struct LoginResult {
    bool success = false;
    std::string error;
    std::string session_key;
    std::optional<int> kicked_connection_id;
};

class SessionManager {
public:
    using PresenceCallback = std::function<void(std::uint64_t uid, bool online)>;

    SessionManager(
        TokenAuthenticator& authenticator,
        common::redis_client::RedisClient& redis,
        int heartbeat_timeout_sec);

    LoginResult login(std::uint64_t uid, std::string_view token, int connection_id, std::string ip);
    [[nodiscard]] bool authenticate(std::uint64_t uid, std::string_view session_key) const;
    void refresh_heartbeat(int connection_id);
    [[nodiscard]] std::vector<int> collect_expired_connections() const;
    void disconnect(int connection_id);

    [[nodiscard]] std::optional<SessionInfo> find_by_uid(std::uint64_t uid) const;
    [[nodiscard]] std::optional<SessionInfo> find_by_connection(int connection_id) const;
    [[nodiscard]] std::optional<std::uint64_t> uid_for_connection(int connection_id) const;
    [[nodiscard]] std::vector<std::uint64_t> online_users() const;

    void set_player_state(std::uint64_t uid, PlayerState state);
    [[nodiscard]] PlayerState player_state(std::uint64_t uid) const;
    void set_presence_callback(PresenceCallback callback);

private:
    [[nodiscard]] std::string generate_session_key(std::uint64_t uid) const;
    void persist_session_locked(const SessionInfo& session);

    TokenAuthenticator& authenticator_;
    common::redis_client::RedisClient& redis_;
    const std::chrono::seconds heartbeat_timeout_;
    mutable std::mutex mutex_;
    std::unordered_map<std::uint64_t, SessionInfo> sessions_by_uid_;
    std::unordered_map<int, std::uint64_t> uid_by_connection_;
    PresenceCallback presence_callback_;
};

[[nodiscard]] std::string to_string(PlayerState state);

}  // namespace mmo::gateway
