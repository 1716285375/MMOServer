#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>

#include "common/logger/async_logger.h"
#include "common/protocol/message.h"
#include "gateway/router.h"
#include "gateway/session_manager.h"

namespace mmo::gateway {

class GatewayServer {
public:
    GatewayServer(
        std::uint16_t port,
        int login_timeout_sec,
        common::logger::AsyncLogger& logger,
        Router& router,
        SessionManager& session_manager);
    ~GatewayServer();

    GatewayServer(const GatewayServer&) = delete;
    GatewayServer& operator=(const GatewayServer&) = delete;

    bool start();
    void stop();

    bool send_to_uid(std::uint64_t uid, const common::protocol::Message& message);
    bool send_to_connection(int connection_id, const common::protocol::Message& message);
    void broadcast(const common::protocol::Message& message);
    void close_connection(int connection_id, std::string reason);

private:
    struct Connection {
        int fd = -1;
        std::string ip;
        std::string read_buffer;
        std::deque<std::string> write_queue;
        std::chrono::steady_clock::time_point accepted_at{};
    };

    bool initialize_runtime();
    void run();
    void drain_wake_fd() const;
    void accept_new_connections();
    void handle_read(int connection_id);
    void handle_write(int connection_id);
    void sweep_timeouts();
    void register_epoll_fd(int fd, std::uint32_t events);
    void update_epoll_fd(int fd, std::uint32_t events);
    void close_connection_internal(int connection_id, const std::string& reason);

    std::uint16_t port_;
    int login_timeout_sec_;
    common::logger::AsyncLogger& logger_;
    Router& router_;
    SessionManager& session_manager_;

    std::atomic<bool> running_{false};
    std::thread loop_thread_;
    int epoll_fd_ = -1;
    int listen_fd_ = -1;
    int wake_fd_ = -1;

    mutable std::mutex connections_mutex_;
    std::unordered_map<int, Connection> connections_;
    std::chrono::steady_clock::time_point last_timeout_scan_{};
};

}  // namespace mmo::gateway
