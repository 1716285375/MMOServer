#include "common/storage/player_store.h"

namespace mmo::common::storage {

void PlayerStore::upsert(PlayerProfile profile) {
    std::lock_guard<std::mutex> lock(mutex_);
    players_[profile.uid] = std::move(profile);
}

std::optional<PlayerProfile> PlayerStore::get(std::uint64_t uid) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = players_.find(uid);
    if (iter == players_.end()) {
        return std::nullopt;
    }
    return iter->second;
}

std::vector<PlayerProfile> PlayerStore::list_all() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<PlayerProfile> profiles;
    profiles.reserve(players_.size());
    for (const auto& [uid, profile] : players_) {
        (void)uid;
        profiles.push_back(profile);
    }
    return profiles;
}

bool PlayerStore::update_score(std::uint64_t uid, int delta) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto iter = players_.find(uid);
    if (iter == players_.end()) {
        return false;
    }
    iter->second.score += delta;
    return true;
}

}  // namespace mmo::common::storage
