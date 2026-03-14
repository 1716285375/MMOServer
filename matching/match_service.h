#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/config/config_manager.h"
#include "common/logger/async_logger.h"
#include "common/redis_client/redis_client.h"
#include "matching/room_service.h"

namespace mmo::matching {

struct MatchEntry {
    std::uint64_t uid = 0;
    int score = 0;
    std::string mode;
    std::chrono::steady_clock::time_point enqueue_time{};
};

class MatchService {
public:
    using MatchSuccessCallback = std::function<void(const RoomInfo&)>;

    MatchService(
        common::config::ConfigManager& config_manager,
        common::redis_client::RedisClient& redis,
        RoomService& room_service,
        common::logger::AsyncLogger& logger);
    ~MatchService();

    MatchService(const MatchService&) = delete;
    MatchService& operator=(const MatchService&) = delete;

    bool join(std::uint64_t uid, int score, std::string mode);
    bool cancel(std::uint64_t uid);
    [[nodiscard]] std::size_t pending_count(const std::string& mode) const;

    bool start();
    void stop();
    bool run_round_once();
    void set_match_success_callback(MatchSuccessCallback callback);

private:
    [[nodiscard]] int players_required(const std::string& mode) const;
    [[nodiscard]] int tolerance_for(std::chrono::seconds wait_time, const common::config::MatchConfig& config) const;
    void worker_loop();
    [[nodiscard]] std::vector<MatchEntry> load_queue(const std::string& mode) const;

    common::config::ConfigManager& config_manager_;
    common::redis_client::RedisClient& redis_;
    RoomService& room_service_;
    common::logger::AsyncLogger& logger_;

    mutable std::mutex mutex_;
    std::atomic<bool> running_{false};
    std::thread worker_;
    MatchSuccessCallback match_success_callback_;
};

}  // namespace mmo::matching
