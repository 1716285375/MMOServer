#include "common/logger/async_logger.h"

#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <sstream>

namespace mmo::common::logger {

AsyncLogger::AsyncLogger(std::string log_path) {
    std::filesystem::create_directories(std::filesystem::path(log_path).parent_path());
    file_.open(log_path, std::ios::out | std::ios::app);
    worker_ = std::thread([this]() { worker_loop(); });
}

AsyncLogger::~AsyncLogger() {
    stop();
}

void AsyncLogger::log(LogLevel level, std::string component, LogContext context, std::string message) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return;
        }
        queue_.push_back({level, std::move(component), std::move(context), std::move(message)});
    }
    cv_.notify_one();
}

void AsyncLogger::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return;
        }
        stopping_ = true;
    }
    cv_.notify_all();
    if (worker_.joinable()) {
        worker_.join();
    }
    if (file_.is_open()) {
        file_.flush();
        file_.close();
    }
}

void AsyncLogger::worker_loop() {
    while (true) {
        Entry entry;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this]() { return stopping_ || !queue_.empty(); });
            if (stopping_ && queue_.empty()) {
                return;
            }
            entry = std::move(queue_.front());
            queue_.pop_front();
        }

        const std::string line = format_entry(entry);
        std::cout << line << '\n';
        if (file_.is_open()) {
            file_ << line << '\n';
            file_.flush();
        }
    }
}

std::string AsyncLogger::format_entry(const Entry& entry) const {
    const auto now = std::chrono::system_clock::now();
    const auto time_t = std::chrono::system_clock::to_time_t(now);
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count() % 1000;

    std::tm local_tm{};
    localtime_r(&time_t, &local_tm);

    std::ostringstream stream;
    stream << '[' << std::put_time(&local_tm, "%Y-%m-%d %H:%M:%S") << '.'
           << std::setw(3) << std::setfill('0') << millis << "] "
           << '[' << to_string(entry.level) << "] "
           << "[tid:" << std::this_thread::get_id() << "] "
           << '[' << entry.component << "] ";
    if (entry.context.uid.has_value()) {
        stream << "[uid:" << *entry.context.uid << "] ";
    }
    if (entry.context.room_id.has_value()) {
        stream << "[room:" << *entry.context.room_id << "] ";
    }
    stream << entry.message;
    return stream.str();
}

std::string to_string(LogLevel level) {
    switch (level) {
        case LogLevel::kDebug:
            return "DEBUG";
        case LogLevel::kInfo:
            return "INFO";
        case LogLevel::kWarn:
            return "WARN";
        case LogLevel::kError:
            return "ERROR";
        case LogLevel::kFatal:
            return "FATAL";
    }
    return "INFO";
}

}  // namespace mmo::common::logger
