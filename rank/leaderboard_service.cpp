#include "rank/leaderboard_service.h"

#include <algorithm>
#include <unordered_set>

namespace mmo::rank {

LeaderboardService::LeaderboardService(
    common::storage::PlayerStore& player_store,
    common::redis_client::RedisClient& redis)
    : player_store_(player_store), redis_(redis) {}

void LeaderboardService::rebuild_from_player_store() {
    const auto key = make_key("score", "alltime");
    (void)redis_.del(key);
    const auto players = player_store_.list_all();
    for (const auto& player : players) {
        (void)redis_.zadd(key, player.score, std::to_string(player.uid));
    }
}

bool LeaderboardService::update_score(std::uint64_t uid, int delta) {
    if (!player_store_.update_score(uid, delta)) {
        return false;
    }
    const auto profile = player_store_.get(uid);
    if (!profile.has_value()) {
        return false;
    }
    return redis_.zadd(make_key("score", "alltime"), profile->score, std::to_string(uid));
}

std::vector<RankEntry> LeaderboardService::top_n(
    const std::string& rank_type,
    const std::string& period,
    std::size_t limit) const {
    auto entries = sorted_entries(make_key(rank_type, period));
    if (entries.size() > limit) {
        entries.resize(limit);
    }
    return entries;
}

std::optional<RankEntry> LeaderboardService::rank_of(
    std::uint64_t uid,
    const std::string& rank_type,
    const std::string& period) const {
    const auto key = make_key(rank_type, period);
    const auto rank = redis_.zrevrank(key, std::to_string(uid));
    const auto score = redis_.zscore(key, std::to_string(uid));
    if (!rank.has_value() || !score.has_value()) {
        return std::nullopt;
    }
    return RankEntry{uid, static_cast<int>(*score), static_cast<int>(*rank + 1)};
}

std::vector<RankEntry> LeaderboardService::friend_rank(
    const std::vector<std::uint64_t>& friends,
    const std::string& rank_type,
    const std::string& period) const {
    std::vector<RankEntry> entries;
    const auto key = make_key(rank_type, period);
    for (std::uint64_t uid : friends) {
        const auto score = redis_.zscore(key, std::to_string(uid));
        if (!score.has_value()) {
            continue;
        }
        entries.push_back({uid, static_cast<int>(*score), 0});
    }
    std::sort(
        entries.begin(),
        entries.end(),
        [](const RankEntry& lhs, const RankEntry& rhs) {
            if (lhs.score == rhs.score) {
                return lhs.uid < rhs.uid;
            }
            return lhs.score > rhs.score;
        });
    for (std::size_t i = 0; i < entries.size(); ++i) {
        entries[i].rank = static_cast<int>(i + 1);
    }
    return entries;
}

std::string LeaderboardService::make_key(const std::string& rank_type, const std::string& period) {
    return "rank:" + rank_type + ':' + period;
}

std::vector<RankEntry> LeaderboardService::sorted_entries(const std::string& key) const {
    std::vector<RankEntry> entries;
    const auto values = redis_.zrange_withscores(key, 0, -1, true);
    entries.reserve(values.size());
    for (std::size_t i = 0; i < values.size(); ++i) {
        entries.push_back({
            static_cast<std::uint64_t>(std::stoull(values[i].first)),
            static_cast<int>(values[i].second),
            static_cast<int>(i + 1),
        });
    }
    return entries;
}

}  // namespace mmo::rank
