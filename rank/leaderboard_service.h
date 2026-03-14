#pragma once

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/redis_client/redis_client.h"
#include "common/storage/player_store.h"

namespace mmo::rank {

struct RankEntry {
    std::uint64_t uid = 0;
    int score = 0;
    int rank = 0;
};

class LeaderboardService {
public:
    LeaderboardService(
        common::storage::PlayerStore& player_store,
        common::redis_client::RedisClient& redis);

    void rebuild_from_player_store();
    bool update_score(std::uint64_t uid, int delta);
    [[nodiscard]] std::vector<RankEntry> top_n(
        const std::string& rank_type = "score",
        const std::string& period = "alltime",
        std::size_t limit = 100) const;
    [[nodiscard]] std::optional<RankEntry> rank_of(
        std::uint64_t uid,
        const std::string& rank_type = "score",
        const std::string& period = "alltime") const;
    [[nodiscard]] std::vector<RankEntry> friend_rank(
        const std::vector<std::uint64_t>& friends,
        const std::string& rank_type = "score",
        const std::string& period = "alltime") const;

private:
    [[nodiscard]] static std::string make_key(const std::string& rank_type, const std::string& period);
    [[nodiscard]] std::vector<RankEntry> sorted_entries(const std::string& key) const;

    common::storage::PlayerStore& player_store_;
    common::redis_client::RedisClient& redis_;
};

}  // namespace mmo::rank
