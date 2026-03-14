#include "matching/match_service.h"

#include <algorithm>
#include <cmath>
#include <limits>

namespace mmo::matching {

MatchService::MatchService(
    common::config::ConfigManager& config_manager,
    common::redis_client::RedisClient& redis,
    RoomService& room_service,
    common::logger::AsyncLogger& logger)
    : config_manager_(config_manager), redis_(redis), room_service_(room_service), logger_(logger) {}

MatchService::~MatchService() {
    stop();
}

bool MatchService::join(std::uint64_t uid, int score, std::string mode) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (redis_.exists("match:user:" + std::to_string(uid))) {
        return false;
    }
    const auto now = std::chrono::system_clock::now();
    const auto now_epoch =
        std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch()).count();
    (void)redis_.set_string("match:user:" + std::to_string(uid), mode);
    (void)redis_.zadd("match:pool:" + mode, score, std::to_string(uid));
    (void)redis_.hset("match:wait:" + mode, std::to_string(uid), std::to_string(now_epoch));
    (void)redis_.sadd("match:modes", mode);
    return true;
}

bool MatchService::cancel(std::uint64_t uid) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto mode = redis_.get_string("match:user:" + std::to_string(uid));
    if (!mode.has_value()) {
        return false;
    }
    (void)redis_.zrem("match:pool:" + *mode, std::to_string(uid));
    (void)redis_.hdel("match:wait:" + *mode, std::to_string(uid));
    (void)redis_.del("match:user:" + std::to_string(uid));
    return true;
}

std::size_t MatchService::pending_count(const std::string& mode) const {
    return redis_.zcard("match:pool:" + mode);
}

bool MatchService::start() {
    if (running_.exchange(true)) {
        return true;
    }
    worker_ = std::thread([this]() { worker_loop(); });
    return true;
}

void MatchService::stop() {
    if (!running_.exchange(false)) {
        return;
    }
    if (worker_.joinable()) {
        worker_.join();
    }
}

bool MatchService::run_round_once() {
    config_manager_.reload_if_changed();
    const common::config::MatchConfig config = config_manager_.match_config();

    struct PendingRoom {
        std::string mode;
        std::vector<std::uint64_t> players;
    };

    std::vector<PendingRoom> completed_matches;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto now = std::chrono::steady_clock::now();
        const auto modes = redis_.smembers("match:modes");
        for (const auto& mode : modes) {
            auto queue = load_queue(mode);
            if (queue.empty()) {
                continue;
            }

            std::sort(
                queue.begin(),
                queue.end(),
                [](const MatchEntry& lhs, const MatchEntry& rhs) {
                    if (lhs.score == rhs.score) {
                        return lhs.enqueue_time < rhs.enqueue_time;
                    }
                    return lhs.score < rhs.score;
                });

            const int required = players_required(mode);
            std::vector<bool> used(queue.size(), false);
            for (std::size_t i = 0; i < queue.size(); ++i) {
                if (used[i]) {
                    continue;
                }

                const MatchEntry& anchor = queue[i];
                std::vector<std::size_t> picked{i};
                const auto anchor_wait = std::chrono::duration_cast<std::chrono::seconds>(now - anchor.enqueue_time);
                const int anchor_tolerance = tolerance_for(anchor_wait, config);

                for (std::size_t j = i + 1; j < queue.size() && static_cast<int>(picked.size()) < required; ++j) {
                    if (used[j]) {
                        continue;
                    }
                    const MatchEntry& candidate = queue[j];
                    const auto candidate_wait = std::chrono::duration_cast<std::chrono::seconds>(now - candidate.enqueue_time);
                    const int tolerance = std::max(anchor_tolerance, tolerance_for(candidate_wait, config));
                    if (std::abs(candidate.score - anchor.score) <= tolerance) {
                        picked.push_back(j);
                    }
                }

                if (static_cast<int>(picked.size()) == required) {
                    PendingRoom room;
                    room.mode = mode;
                    for (std::size_t index : picked) {
                        used[index] = true;
                        room.players.push_back(queue[index].uid);
                        (void)redis_.zrem("match:pool:" + mode, std::to_string(queue[index].uid));
                        (void)redis_.hdel("match:wait:" + mode, std::to_string(queue[index].uid));
                        (void)redis_.del("match:user:" + std::to_string(queue[index].uid));
                    }
                    completed_matches.push_back(std::move(room));
                }
            }
        }
    }

    for (const auto& pending : completed_matches) {
        RoomInfo room = room_service_.create_room(pending.mode, pending.players);
        common::logger::LogContext context;
        if (!pending.players.empty()) {
            context.uid = pending.players[0];
        }
        context.room_id = room.room_id;
        logger_.log(
            common::logger::LogLevel::kInfo,
            "matching",
            context,
            "match success for mode=" + pending.mode);
        if (match_success_callback_) {
            match_success_callback_(room);
        }
    }

    return !completed_matches.empty();
}

void MatchService::set_match_success_callback(MatchSuccessCallback callback) {
    match_success_callback_ = std::move(callback);
}

int MatchService::players_required(const std::string& mode) const {
    if (mode == "1v1") {
        return 2;
    }
    if (mode == "5v5") {
        return 10;
    }
    return config_manager_.match_config().players_per_room;
}

int MatchService::tolerance_for(std::chrono::seconds wait_time, const common::config::MatchConfig& config) const {
    if (wait_time <= std::chrono::seconds(10)) {
        return config.initial_tolerance;
    }
    if (wait_time <= std::chrono::seconds(20)) {
        return config.expand_tolerance_small;
    }
    if (wait_time <= std::chrono::seconds(40)) {
        return config.expand_tolerance_medium;
    }
    return std::numeric_limits<int>::max();
}

void MatchService::worker_loop() {
    while (running_) {
        const auto config = config_manager_.match_config();
        (void)run_round_once();
        std::this_thread::sleep_for(std::chrono::milliseconds(config.match_interval_ms));
    }
}

std::vector<MatchEntry> MatchService::load_queue(const std::string& mode) const {
    std::vector<MatchEntry> queue;
    const auto wait_map = redis_.hgetall("match:wait:" + mode);
    const auto members = redis_.zrange_withscores("match:pool:" + mode, 0, -1);
    const auto now_system = std::chrono::system_clock::now();
    const auto now_epoch = std::chrono::duration_cast<std::chrono::seconds>(now_system.time_since_epoch()).count();

    queue.reserve(members.size());
    for (const auto& [member, score] : members) {
        MatchEntry entry;
        entry.uid = static_cast<std::uint64_t>(std::stoull(member));
        entry.score = static_cast<int>(score);
        entry.mode = mode;
        auto iter = wait_map.find(member);
        std::int64_t wait_epoch = now_epoch;
        if (iter != wait_map.end()) {
            wait_epoch = std::stoll(iter->second);
        }
        const auto wait_seconds = std::max<std::int64_t>(0, now_epoch - wait_epoch);
        entry.enqueue_time = std::chrono::steady_clock::now() - std::chrono::seconds(wait_seconds);
        queue.push_back(entry);
    }
    return queue;
}

}  // namespace mmo::matching
