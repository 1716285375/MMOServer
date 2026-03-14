#pragma once

#include <filesystem>
#include <mutex>
#include <string>

namespace mmo::common::config {

struct MatchConfig {
    int initial_tolerance = 50;
    int expand_tolerance_small = 150;
    int expand_tolerance_medium = 400;
    int match_interval_ms = 500;
    int login_timeout_sec = 10;
    int heartbeat_interval_sec = 15;
    int heartbeat_timeout_sec = 45;
    int players_per_room = 2;
    std::string default_mode = "1v1";
    std::string game_server_addr = "127.0.0.1:9100";
    std::string redis_host = "127.0.0.1";
    int redis_port = 6379;
    std::string redis_prefix = "mmo:";
    std::string mysql_host = "127.0.0.1";
    int mysql_port = 3306;
    std::string mysql_user = "mmo";
    std::string mysql_password = "mmo";
    std::string mysql_database = "mmo";
    std::string mysql_container = "mmo-mysql";
    std::string kafka_bootstrap_servers = "127.0.0.1:9092";
    std::string kafka_container = "mmo-kafka";
    std::string kafka_topic_prefix;
};

class ConfigManager {
public:
    explicit ConfigManager(std::string config_path);

    bool load();
    bool reload_if_changed();

    [[nodiscard]] MatchConfig match_config() const;
    [[nodiscard]] std::string config_path() const;

private:
    bool load_locked();

    std::string config_path_;
    mutable std::mutex mutex_;
    MatchConfig match_config_;
    std::filesystem::file_time_type last_write_time_{};
};

}  // namespace mmo::common::config
