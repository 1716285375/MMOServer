#pragma once

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <fstream>
#include <mutex>
#include <optional>
#include <string>
#include <thread>

namespace mmo::common::logger {

enum class LogLevel {
    kDebug,
    kInfo,
    kWarn,
    kError,
    kFatal,
};

struct LogContext {
    std::optional<std::uint64_t> uid;
    std::optional<std::uint64_t> room_id;
};

class AsyncLogger {
public:
    explicit AsyncLogger(std::string log_path = "logs/mmo_server.log");
    ~AsyncLogger();

    AsyncLogger(const AsyncLogger&) = delete;
    AsyncLogger& operator=(const AsyncLogger&) = delete;

    void log(LogLevel level, std::string component, LogContext context, std::string message);
    void stop();

private:
    struct Entry {
        LogLevel level = LogLevel::kInfo;
        std::string component;
        LogContext context;
        std::string message;
    };

    void worker_loop();
    [[nodiscard]] std::string format_entry(const Entry& entry) const;

    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<Entry> queue_;
    bool stopping_ = false;
    std::thread worker_;
    std::ofstream file_;
};

[[nodiscard]] std::string to_string(LogLevel level);

}  // namespace mmo::common::logger
