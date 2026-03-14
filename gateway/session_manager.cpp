#include "gateway/session_manager.h"

#include <random>
#include <sstream>

namespace mmo::gateway {

SessionManager::SessionManager(
    TokenAuthenticator& authenticator,
    common::redis_client::RedisClient& redis,
    int heartbeat_timeout_sec)
    : authenticator_(authenticator), redis_(redis), heartbeat_timeout_(heartbeat_timeout_sec) {}

LoginResult SessionManager::login(std::uint64_t uid, std::string_view token, int connection_id, std::string ip) {
    LoginResult result;
    if (!authenticator_.validate(uid, token)) {
        result.error = "invalid token";
        return result;
    }

    std::optional<int> kicked_connection;
    bool became_online = false;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto now = std::chrono::steady_clock::now();
        auto iter = sessions_by_uid_.find(uid);
        if (iter != sessions_by_uid_.end()) {
            kicked_connection = iter->second.connection_id;
            uid_by_connection_.erase(iter->second.connection_id);
        } else {
            became_online = true;
        }

        SessionInfo session;
        session.uid = uid;
        session.connection_id = connection_id;
        session.ip = std::move(ip);
        session.session_key = generate_session_key(uid);
        session.login_at = now;
        session.last_heartbeat = now;
        session.state = PlayerState::kIdle;

        sessions_by_uid_[uid] = session;
        uid_by_connection_[connection_id] = uid;
        persist_session_locked(session);
        (void)redis_.set_string("player:state:" + std::to_string(uid), to_string(PlayerState::kIdle), 3600);
        (void)redis_.sadd("online:users", std::to_string(uid));
        result.success = true;
        result.session_key = session.session_key;
        result.kicked_connection_id = kicked_connection;
    }

    if (became_online && presence_callback_) {
        presence_callback_(uid, true);
    }

    return result;
}

bool SessionManager::authenticate(std::uint64_t uid, std::string_view session_key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = sessions_by_uid_.find(uid);
    if (iter == sessions_by_uid_.end()) {
        return false;
    }
    return iter->second.session_key == session_key;
}

void SessionManager::refresh_heartbeat(int connection_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto uid_iter = uid_by_connection_.find(connection_id);
    if (uid_iter == uid_by_connection_.end()) {
        return;
    }
    auto session_iter = sessions_by_uid_.find(uid_iter->second);
    if (session_iter == sessions_by_uid_.end()) {
        return;
    }
    session_iter->second.last_heartbeat = std::chrono::steady_clock::now();
    persist_session_locked(session_iter->second);
    (void)redis_.expire("player:state:" + std::to_string(session_iter->second.uid), 3600);
}

std::vector<int> SessionManager::collect_expired_connections() const {
    std::vector<int> expired;
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& [uid, session] : sessions_by_uid_) {
        (void)uid;
        if (now - session.last_heartbeat > heartbeat_timeout_) {
            expired.push_back(session.connection_id);
        }
    }
    return expired;
}

void SessionManager::disconnect(int connection_id) {
    std::optional<std::uint64_t> uid;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto uid_iter = uid_by_connection_.find(connection_id);
        if (uid_iter == uid_by_connection_.end()) {
            return;
        }
        uid = uid_iter->second;
        uid_by_connection_.erase(uid_iter);
        sessions_by_uid_.erase(*uid);
    }

    if (uid.has_value()) {
        (void)redis_.del("sess:" + std::to_string(*uid));
        (void)redis_.del("player:state:" + std::to_string(*uid));
        (void)redis_.srem("online:users", std::to_string(*uid));
    }

    if (uid.has_value() && presence_callback_) {
        presence_callback_(*uid, false);
    }
}

std::optional<SessionInfo> SessionManager::find_by_uid(std::uint64_t uid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = sessions_by_uid_.find(uid);
    if (iter == sessions_by_uid_.end()) {
        return std::nullopt;
    }
    return iter->second;
}

std::optional<SessionInfo> SessionManager::find_by_connection(int connection_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto uid_iter = uid_by_connection_.find(connection_id);
    if (uid_iter == uid_by_connection_.end()) {
        return std::nullopt;
    }
    const auto session_iter = sessions_by_uid_.find(uid_iter->second);
    if (session_iter == sessions_by_uid_.end()) {
        return std::nullopt;
    }
    return session_iter->second;
}

std::optional<std::uint64_t> SessionManager::uid_for_connection(int connection_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = uid_by_connection_.find(connection_id);
    if (iter == uid_by_connection_.end()) {
        return std::nullopt;
    }
    return iter->second;
}

std::vector<std::uint64_t> SessionManager::online_users() const {
    std::vector<std::uint64_t> result;
    for (const auto& member : redis_.smembers("online:users")) {
        try {
            result.push_back(static_cast<std::uint64_t>(std::stoull(member)));
        } catch (...) {
        }
    }
    return result;
}

void SessionManager::set_player_state(std::uint64_t uid, PlayerState state) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = sessions_by_uid_.find(uid);
    if (iter != sessions_by_uid_.end()) {
        iter->second.state = state;
        persist_session_locked(iter->second);
    }
    (void)redis_.set_string("player:state:" + std::to_string(uid), to_string(state), 3600);
}

PlayerState SessionManager::player_state(std::uint64_t uid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = sessions_by_uid_.find(uid);
    if (iter == sessions_by_uid_.end()) {
        const auto value = redis_.get_string("player:state:" + std::to_string(uid));
        if (!value.has_value()) {
            return PlayerState::kIdle;
        }
        if (*value == "matching") {
            return PlayerState::kMatching;
        }
        if (*value == "in_room") {
            return PlayerState::kInRoom;
        }
        if (*value == "in_game") {
            return PlayerState::kInGame;
        }
        return PlayerState::kIdle;
    }
    return iter->second.state;
}

void SessionManager::set_presence_callback(PresenceCallback callback) {
    std::lock_guard<std::mutex> lock(mutex_);
    presence_callback_ = std::move(callback);
}

std::string SessionManager::generate_session_key(std::uint64_t uid) const {
    thread_local std::mt19937_64 rng{std::random_device{}()};
    std::ostringstream stream;
    stream << uid << '-'
           << std::hex << rng() << rng();
    return stream.str();
}

void SessionManager::persist_session_locked(const SessionInfo& session) {
    const auto now_millis = std::chrono::duration_cast<std::chrono::milliseconds>(
                                session.last_heartbeat.time_since_epoch())
                                .count();
    const auto login_millis =
        std::chrono::duration_cast<std::chrono::milliseconds>(session.login_at.time_since_epoch()).count();

    (void)redis_.hset(
        "sess:" + std::to_string(session.uid),
        {
            {"uid", std::to_string(session.uid)},
            {"connection_id", std::to_string(session.connection_id)},
            {"ip", session.ip},
            {"session_key", session.session_key},
            {"login_at_ms", std::to_string(login_millis)},
            {"last_heartbeat_ms", std::to_string(now_millis)},
            {"state", to_string(session.state)},
        });
    (void)redis_.expire("sess:" + std::to_string(session.uid), 1800);
}

std::string to_string(PlayerState state) {
    switch (state) {
        case PlayerState::kIdle:
            return "idle";
        case PlayerState::kMatching:
            return "matching";
        case PlayerState::kInRoom:
            return "in_room";
        case PlayerState::kInGame:
            return "in_game";
    }
    return "idle";
}

}  // namespace mmo::gateway
