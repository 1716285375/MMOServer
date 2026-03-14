#include "common/config/config_manager.h"

#include <fstream>
#include <sstream>
#include <unordered_map>

namespace mmo::common::config {

namespace {

std::string trim(std::string value) {
    const auto begin = value.find_first_not_of(" \t\r\n");
    if (begin == std::string::npos) {
        return {};
    }
    const auto end = value.find_last_not_of(" \t\r\n");
    return value.substr(begin, end - begin + 1);
}

std::string strip_comment(std::string line) {
    const auto pos = line.find("--");
    if (pos == std::string::npos) {
        return line;
    }
    return line.substr(0, pos);
}

}  // namespace

ConfigManager::ConfigManager(std::string config_path) : config_path_(std::move(config_path)) {
    (void)load();
}

bool ConfigManager::load() {
    std::lock_guard<std::mutex> lock(mutex_);
    return load_locked();
}

bool ConfigManager::reload_if_changed() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!std::filesystem::exists(config_path_)) {
        return false;
    }
    const auto current = std::filesystem::last_write_time(config_path_);
    if (current == last_write_time_) {
        return true;
    }
    return load_locked();
}

MatchConfig ConfigManager::match_config() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return match_config_;
}

std::string ConfigManager::config_path() const {
    return config_path_;
}

bool ConfigManager::load_locked() {
    std::ifstream file(config_path_);
    if (!file.is_open()) {
        return false;
    }

    MatchConfig config = match_config_;
    std::string line;
    while (std::getline(file, line)) {
        line = trim(strip_comment(line));
        if (line.empty() || line == "return {" || line == "}") {
            continue;
        }
        if (!line.empty() && line.back() == ',') {
            line.pop_back();
        }
        const auto pos = line.find('=');
        if (pos == std::string::npos) {
            continue;
        }
        const std::string key = trim(line.substr(0, pos));
        std::string value = trim(line.substr(pos + 1));
        if (value.size() >= 2 && value.front() == '"' && value.back() == '"') {
            value = value.substr(1, value.size() - 2);
        }

        if (key == "initial_tolerance") {
            config.initial_tolerance = std::stoi(value);
        } else if (key == "expand_tolerance_small") {
            config.expand_tolerance_small = std::stoi(value);
        } else if (key == "expand_tolerance_medium") {
            config.expand_tolerance_medium = std::stoi(value);
        } else if (key == "match_interval_ms") {
            config.match_interval_ms = std::stoi(value);
        } else if (key == "login_timeout_sec") {
            config.login_timeout_sec = std::stoi(value);
        } else if (key == "heartbeat_interval_sec") {
            config.heartbeat_interval_sec = std::stoi(value);
        } else if (key == "heartbeat_timeout_sec") {
            config.heartbeat_timeout_sec = std::stoi(value);
        } else if (key == "players_per_room") {
            config.players_per_room = std::stoi(value);
        } else if (key == "default_mode") {
            config.default_mode = value;
        } else if (key == "game_server_addr") {
            config.game_server_addr = value;
        } else if (key == "redis_host") {
            config.redis_host = value;
        } else if (key == "redis_port") {
            config.redis_port = std::stoi(value);
        } else if (key == "redis_prefix") {
            config.redis_prefix = value;
        } else if (key == "mysql_host") {
            config.mysql_host = value;
        } else if (key == "mysql_port") {
            config.mysql_port = std::stoi(value);
        } else if (key == "mysql_user") {
            config.mysql_user = value;
        } else if (key == "mysql_password") {
            config.mysql_password = value;
        } else if (key == "mysql_database") {
            config.mysql_database = value;
        } else if (key == "mysql_container") {
            config.mysql_container = value;
        } else if (key == "kafka_bootstrap_servers") {
            config.kafka_bootstrap_servers = value;
        } else if (key == "kafka_container") {
            config.kafka_container = value;
        } else if (key == "kafka_topic_prefix") {
            config.kafka_topic_prefix = value;
        }
    }

    match_config_ = config;
    last_write_time_ = std::filesystem::exists(config_path_)
                           ? std::filesystem::last_write_time(config_path_)
                           : std::filesystem::file_time_type{};
    return true;
}

}  // namespace mmo::common::config
