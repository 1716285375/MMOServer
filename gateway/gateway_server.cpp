#include "gateway/gateway_server.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <vector>

namespace mmo::gateway {

namespace {

constexpr std::uint32_t kBaseConnectionEvents = EPOLLIN | EPOLLET | EPOLLRDHUP;

bool set_non_blocking(int fd) {
    const int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

void set_keepalive(int fd) {
    const int enable = 1;
    const int idle = 60;
    const int interval = 10;
    const int count = 3;
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &enable, sizeof(enable));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &interval, sizeof(interval));
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &count, sizeof(count));
}

std::string ip_from_sockaddr(const sockaddr_in& address) {
    char buffer[INET_ADDRSTRLEN] = {0};
    inet_ntop(AF_INET, &address.sin_addr, buffer, sizeof(buffer));
    return buffer;
}

}  // namespace

GatewayServer::GatewayServer(
    std::uint16_t port,
    int login_timeout_sec,
    common::logger::AsyncLogger& logger,
    Router& router,
    SessionManager& session_manager)
    : port_(port),
      login_timeout_sec_(login_timeout_sec),
      logger_(logger),
      router_(router),
      session_manager_(session_manager) {}

GatewayServer::~GatewayServer() {
    stop();
}

bool GatewayServer::start() {
    if (running_.exchange(true)) {
        return true;
    }

    if (!initialize_runtime()) {
        running_ = false;
        return false;
    }

    loop_thread_ = std::thread([this]() { run(); });
    return true;
}

void GatewayServer::stop() {
    if (!running_.exchange(false)) {
        return;
    }

    if (wake_fd_ >= 0) {
        const std::uint64_t one = 1;
        (void)write(wake_fd_, &one, sizeof(one));
    }

    if (loop_thread_.joinable()) {
        loop_thread_.join();
    }

    std::vector<int> remaining_connections;
    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        remaining_connections.reserve(connections_.size());
        for (const auto& [fd, connection] : connections_) {
            (void)connection;
            remaining_connections.push_back(fd);
        }
        connections_.clear();
    }

    for (int fd : remaining_connections) {
        session_manager_.disconnect(fd);
        close(fd);
    }

    if (listen_fd_ >= 0) {
        close(listen_fd_);
        listen_fd_ = -1;
    }
    if (wake_fd_ >= 0) {
        close(wake_fd_);
        wake_fd_ = -1;
    }
    if (epoll_fd_ >= 0) {
        close(epoll_fd_);
        epoll_fd_ = -1;
    }
}

bool GatewayServer::send_to_uid(std::uint64_t uid, const common::protocol::Message& message) {
    const auto session = session_manager_.find_by_uid(uid);
    if (!session.has_value()) {
        return false;
    }
    return send_to_connection(session->connection_id, message);
}

bool GatewayServer::send_to_connection(int connection_id, const common::protocol::Message& message) {
    const std::string encoded =
        common::protocol::MessageCodec::encode(message.header.cmd, message.header.sequence, message.body);

    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        const auto iter = connections_.find(connection_id);
        if (iter == connections_.end()) {
            return false;
        }
        iter->second.write_queue.push_back(encoded);
    }

    update_epoll_fd(connection_id, kBaseConnectionEvents | EPOLLOUT);
    return true;
}

void GatewayServer::broadcast(const common::protocol::Message& message) {
    const auto users = session_manager_.online_users();
    for (std::uint64_t uid : users) {
        (void)send_to_uid(uid, message);
    }
}

void GatewayServer::close_connection(int connection_id, std::string reason) {
    close_connection_internal(connection_id, reason);
}

bool GatewayServer::initialize_runtime() {
    const auto fail = [this](const std::string& step) {
        logger_.log(
            common::logger::LogLevel::kError,
            "gateway",
            {},
            step + " failed: " + std::strerror(errno));
        return false;
    };

    epoll_fd_ = epoll_create1(0);
    if (epoll_fd_ < 0) {
        return fail("epoll_create1");
    }

    wake_fd_ = eventfd(0, EFD_NONBLOCK);
    if (wake_fd_ < 0) {
        return fail("eventfd");
    }

    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        return fail("socket");
    }

    const int reuse = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    if (!set_non_blocking(listen_fd_)) {
        return fail("fcntl");
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(port_);

    if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        return fail("bind");
    }

    if (listen(listen_fd_, SOMAXCONN) < 0) {
        return fail("listen");
    }

    register_epoll_fd(listen_fd_, EPOLLIN | EPOLLET);
    register_epoll_fd(wake_fd_, EPOLLIN);
    last_timeout_scan_ = std::chrono::steady_clock::now();

    logger_.log(
        common::logger::LogLevel::kInfo,
        "gateway",
        {},
        "gateway listening on port " + std::to_string(port_));
    return true;
}

void GatewayServer::run() {
    std::vector<epoll_event> events(64);
    while (running_) {
        const int ready = epoll_wait(epoll_fd_, events.data(), static_cast<int>(events.size()), 1000);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            logger_.log(common::logger::LogLevel::kError, "gateway", {}, "epoll_wait failed");
            break;
        }

        for (int i = 0; i < ready; ++i) {
            const int fd = events[static_cast<std::size_t>(i)].data.fd;
            const std::uint32_t event_mask = events[static_cast<std::size_t>(i)].events;
            if (fd == wake_fd_) {
                drain_wake_fd();
                continue;
            }
            if (fd == listen_fd_) {
                accept_new_connections();
                continue;
            }
            if ((event_mask & EPOLLERR) != 0U || (event_mask & EPOLLHUP) != 0U || (event_mask & EPOLLRDHUP) != 0U) {
                close_connection_internal(fd, "peer closed");
                continue;
            }
            if ((event_mask & EPOLLIN) != 0U) {
                handle_read(fd);
            }
            if ((event_mask & EPOLLOUT) != 0U) {
                handle_write(fd);
            }
        }

        sweep_timeouts();
    }
}

void GatewayServer::drain_wake_fd() const {
    std::uint64_t value = 0;
    while (read(wake_fd_, &value, sizeof(value)) > 0) {
    }
}

void GatewayServer::accept_new_connections() {
    while (true) {
        sockaddr_in client_address{};
        socklen_t client_length = sizeof(client_address);
        const int client_fd = accept4(
            listen_fd_,
            reinterpret_cast<sockaddr*>(&client_address),
            &client_length,
            SOCK_NONBLOCK);
        if (client_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return;
            }
            logger_.log(common::logger::LogLevel::kWarn, "gateway", {}, "accept failed");
            return;
        }

        set_keepalive(client_fd);
        register_epoll_fd(client_fd, kBaseConnectionEvents);

        Connection connection;
        connection.fd = client_fd;
        connection.ip = ip_from_sockaddr(client_address);
        connection.accepted_at = std::chrono::steady_clock::now();

        {
            std::lock_guard<std::mutex> lock(connections_mutex_);
            connections_[client_fd] = std::move(connection);
        }

        logger_.log(
            common::logger::LogLevel::kInfo,
            "gateway",
            {},
            "accepted connection fd=" + std::to_string(client_fd));
    }
}

void GatewayServer::handle_read(int connection_id) {
    std::vector<common::protocol::Message> messages;
    std::string ip;
    bool should_close = false;
    std::string error_reason;

    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        auto iter = connections_.find(connection_id);
        if (iter == connections_.end()) {
            return;
        }
        ip = iter->second.ip;

        char buffer[4096];
        while (true) {
            const ssize_t bytes_read = recv(connection_id, buffer, sizeof(buffer), 0);
            if (bytes_read > 0) {
                iter->second.read_buffer.append(buffer, static_cast<std::size_t>(bytes_read));
                continue;
            }
            if (bytes_read == 0) {
                should_close = true;
                error_reason = "client disconnected";
                break;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            should_close = true;
            error_reason = "recv failed";
            break;
        }

        while (!should_close) {
            auto result = common::protocol::MessageCodec::decode_one(iter->second.read_buffer);
            if (result.status == common::protocol::DecodeStatus::kIncomplete) {
                break;
            }
            if (result.status == common::protocol::DecodeStatus::kError) {
                should_close = true;
                error_reason = result.error;
                break;
            }
            messages.push_back(std::move(*result.message));
        }
    }

    if (should_close) {
        close_connection_internal(connection_id, error_reason);
        return;
    }

    for (const auto& message : messages) {
        ConnectionContext context;
        context.connection_id = connection_id;
        context.ip = ip;
        context.uid = session_manager_.uid_for_connection(connection_id);
        const auto responses = router_.dispatch(context, message);
        for (const auto& response : responses) {
            (void)send_to_connection(connection_id, response);
        }
    }
}

void GatewayServer::handle_write(int connection_id) {
    bool keep_writing = false;
    bool should_close = false;

    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        auto iter = connections_.find(connection_id);
        if (iter == connections_.end()) {
            return;
        }

        while (!iter->second.write_queue.empty()) {
            std::string& chunk = iter->second.write_queue.front();
            const ssize_t sent = send(connection_id, chunk.data(), chunk.size(), MSG_NOSIGNAL);
            if (sent < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    keep_writing = true;
                    break;
                }
                should_close = true;
                break;
            }
            if (sent == 0) {
                keep_writing = true;
                break;
            }

            chunk.erase(0, static_cast<std::size_t>(sent));
            if (!chunk.empty()) {
                keep_writing = true;
                break;
            }
            iter->second.write_queue.pop_front();
        }

        keep_writing = keep_writing || !iter->second.write_queue.empty();
    }

    if (should_close) {
        close_connection_internal(connection_id, "send failed");
        return;
    }

    update_epoll_fd(connection_id, keep_writing ? (kBaseConnectionEvents | EPOLLOUT) : kBaseConnectionEvents);
}

void GatewayServer::sweep_timeouts() {
    const auto now = std::chrono::steady_clock::now();
    if (now - last_timeout_scan_ < std::chrono::seconds(1)) {
        return;
    }
    last_timeout_scan_ = now;

    const auto expired_sessions = session_manager_.collect_expired_connections();
    for (int connection_id : expired_sessions) {
        close_connection_internal(connection_id, "heartbeat timeout");
    }

    std::vector<int> unauthenticated_connections;
    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        for (const auto& [fd, connection] : connections_) {
            if (!session_manager_.uid_for_connection(fd).has_value() &&
                now - connection.accepted_at > std::chrono::seconds(login_timeout_sec_)) {
                unauthenticated_connections.push_back(fd);
            }
        }
    }

    for (int connection_id : unauthenticated_connections) {
        close_connection_internal(connection_id, "login timeout");
    }
}

void GatewayServer::register_epoll_fd(int fd, std::uint32_t events) {
    epoll_event event{};
    event.events = events;
    event.data.fd = fd;
    epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &event);
}

void GatewayServer::update_epoll_fd(int fd, std::uint32_t events) {
    if (epoll_fd_ < 0) {
        return;
    }
    epoll_event event{};
    event.events = events;
    event.data.fd = fd;
    epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &event);
}

void GatewayServer::close_connection_internal(int connection_id, const std::string& reason) {
    bool existed = false;
    {
        std::lock_guard<std::mutex> lock(connections_mutex_);
        const auto iter = connections_.find(connection_id);
        if (iter == connections_.end()) {
            return;
        }
        connections_.erase(iter);
        existed = true;
    }

    if (!existed) {
        return;
    }

    epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, connection_id, nullptr);
    session_manager_.disconnect(connection_id);
    close(connection_id);

    logger_.log(
        common::logger::LogLevel::kInfo,
        "gateway",
        {},
        "closed connection fd=" + std::to_string(connection_id) + ", reason=" + reason);
}

}  // namespace mmo::gateway
