#pragma once

#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace mmo::common::storage {

struct PlayerProfile {
    std::uint64_t uid = 0;
    std::string nickname;
    int score = 0;
    std::string rank_tier = "bronze";
};

class PlayerStore {
public:
    void upsert(PlayerProfile profile);
    [[nodiscard]] std::optional<PlayerProfile> get(std::uint64_t uid) const;
    [[nodiscard]] std::vector<PlayerProfile> list_all() const;
    bool update_score(std::uint64_t uid, int delta);

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::uint64_t, PlayerProfile> players_;
};

}  // namespace mmo::common::storage
