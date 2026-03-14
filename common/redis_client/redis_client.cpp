#include "common/redis_client/redis_client.h"

#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <sstream>
#include <stdexcept>

namespace mmo::common::redis_client {

namespace {

std::string to_string_no_trailing_zero(double value) {
    std::ostringstream stream;
    stream << value;
    return stream.str();
}

bool is_ok_reply(const RedisReply& reply) {
    return reply.type == RedisReply::Type::kSimpleString && reply.string_value == "OK";
}

}  // namespace

RedisClient::RedisClient(std::string host, std::uint16_t port, std::string key_prefix)
    : host_(std::move(host)), port_(port), key_prefix_(std::move(key_prefix)) {}

RedisClient::~RedisClient() {
    std::lock_guard<std::mutex> lock(mutex_);
    close_locked();
}

bool RedisClient::ping() {
    const auto reply = command({"PING"}, false);
    return reply.type == RedisReply::Type::kSimpleString && reply.string_value == "PONG";
}

void RedisClient::clear_namespace() {
    if (key_prefix_.empty()) {
        return;
    }
    const auto found_keys = keys("*");
    for (const auto& key : found_keys) {
        (void)del(strip_prefix(key));
    }
}

bool RedisClient::set_string(const std::string& key, const std::string& value, int expire_seconds) {
    std::vector<std::string> args{"SET", key, value};
    if (expire_seconds > 0) {
        args.push_back("EX");
        args.push_back(std::to_string(expire_seconds));
    }
    return is_ok_reply(command(args));
}

std::optional<std::string> RedisClient::get_string(const std::string& key) {
    const auto reply = command({"GET", key});
    if (reply.type == RedisReply::Type::kNull) {
        return std::nullopt;
    }
    if (reply.type != RedisReply::Type::kBulkString) {
        throw std::runtime_error("unexpected GET reply");
    }
    return reply.string_value;
}

bool RedisClient::del(const std::string& key) {
    const auto reply = command({"DEL", key});
    return reply.type == RedisReply::Type::kInteger && reply.integer_value >= 0;
}

bool RedisClient::expire(const std::string& key, int seconds) {
    const auto reply = command({"EXPIRE", key, std::to_string(seconds)});
    return reply.type == RedisReply::Type::kInteger && reply.integer_value == 1;
}

bool RedisClient::exists(const std::string& key) {
    const auto reply = command({"EXISTS", key});
    return reply.type == RedisReply::Type::kInteger && reply.integer_value > 0;
}

bool RedisClient::hset(const std::string& key, const std::unordered_map<std::string, std::string>& field_values) {
    std::vector<std::string> args{"HSET", key};
    for (const auto& [field, value] : field_values) {
        args.push_back(field);
        args.push_back(value);
    }
    const auto reply = command(args);
    return reply.type == RedisReply::Type::kInteger;
}

bool RedisClient::hset(const std::string& key, const std::string& field, const std::string& value) {
    const auto reply = command({"HSET", key, field, value});
    return reply.type == RedisReply::Type::kInteger;
}

std::optional<std::string> RedisClient::hget(const std::string& key, const std::string& field) {
    const auto reply = command({"HGET", key, field});
    if (reply.type == RedisReply::Type::kNull) {
        return std::nullopt;
    }
    if (reply.type != RedisReply::Type::kBulkString) {
        throw std::runtime_error("unexpected HGET reply");
    }
    return reply.string_value;
}

std::unordered_map<std::string, std::string> RedisClient::hgetall(const std::string& key) {
    std::unordered_map<std::string, std::string> result;
    const auto reply = command({"HGETALL", key});
    if (reply.type == RedisReply::Type::kArray) {
        for (std::size_t i = 0; i + 1 < reply.array_values.size(); i += 2) {
            result[reply.array_values[i].string_value] = reply.array_values[i + 1].string_value;
        }
    }
    return result;
}

bool RedisClient::hdel(const std::string& key, const std::string& field) {
    const auto reply = command({"HDEL", key, field});
    return reply.type == RedisReply::Type::kInteger;
}

bool RedisClient::zadd(const std::string& key, double score, const std::string& member) {
    const auto reply = command({"ZADD", key, to_string_no_trailing_zero(score), member});
    return reply.type == RedisReply::Type::kInteger;
}

bool RedisClient::zrem(const std::string& key, const std::string& member) {
    const auto reply = command({"ZREM", key, member});
    return reply.type == RedisReply::Type::kInteger;
}

std::vector<std::pair<std::string, double>> RedisClient::zrange_withscores(
    const std::string& key,
    std::int64_t start,
    std::int64_t stop,
    bool reverse) {
    const auto reply = command({
        reverse ? "ZREVRANGE" : "ZRANGE",
        key,
        std::to_string(start),
        std::to_string(stop),
        "WITHSCORES",
    });

    std::vector<std::pair<std::string, double>> result;
    if (reply.type != RedisReply::Type::kArray) {
        return result;
    }
    for (std::size_t i = 0; i + 1 < reply.array_values.size(); i += 2) {
        result.emplace_back(reply.array_values[i].string_value, std::stod(reply.array_values[i + 1].string_value));
    }
    return result;
}

std::size_t RedisClient::zcard(const std::string& key) {
    const auto reply = command({"ZCARD", key});
    if (reply.type != RedisReply::Type::kInteger) {
        return 0;
    }
    return static_cast<std::size_t>(reply.integer_value);
}

std::optional<std::size_t> RedisClient::zrevrank(const std::string& key, const std::string& member) {
    const auto reply = command({"ZREVRANK", key, member});
    if (reply.type == RedisReply::Type::kNull) {
        return std::nullopt;
    }
    if (reply.type != RedisReply::Type::kInteger) {
        throw std::runtime_error("unexpected ZREVRANK reply");
    }
    return static_cast<std::size_t>(reply.integer_value);
}

std::optional<double> RedisClient::zscore(const std::string& key, const std::string& member) {
    const auto reply = command({"ZSCORE", key, member});
    if (reply.type == RedisReply::Type::kNull) {
        return std::nullopt;
    }
    if (reply.type != RedisReply::Type::kBulkString) {
        throw std::runtime_error("unexpected ZSCORE reply");
    }
    return std::stod(reply.string_value);
}

bool RedisClient::sadd(const std::string& key, const std::string& member) {
    const auto reply = command({"SADD", key, member});
    return reply.type == RedisReply::Type::kInteger;
}

bool RedisClient::srem(const std::string& key, const std::string& member) {
    const auto reply = command({"SREM", key, member});
    return reply.type == RedisReply::Type::kInteger;
}

std::vector<std::string> RedisClient::smembers(const std::string& key) {
    const auto reply = command({"SMEMBERS", key});
    std::vector<std::string> members;
    if (reply.type != RedisReply::Type::kArray) {
        return members;
    }
    for (const auto& child : reply.array_values) {
        members.push_back(child.string_value);
    }
    return members;
}

bool RedisClient::rpush(const std::string& key, const std::string& value) {
    const auto reply = command({"RPUSH", key, value});
    return reply.type == RedisReply::Type::kInteger;
}

bool RedisClient::ltrim(const std::string& key, std::int64_t start, std::int64_t stop) {
    return is_ok_reply(command({"LTRIM", key, std::to_string(start), std::to_string(stop)}));
}

std::vector<std::string> RedisClient::lrange(const std::string& key, std::int64_t start, std::int64_t stop) {
    const auto reply = command({"LRANGE", key, std::to_string(start), std::to_string(stop)});
    std::vector<std::string> values;
    if (reply.type != RedisReply::Type::kArray) {
        return values;
    }
    for (const auto& child : reply.array_values) {
        values.push_back(child.string_value);
    }
    return values;
}

std::vector<std::string> RedisClient::keys(const std::string& pattern) {
    const auto reply = command({"KEYS", key_prefix_ + pattern}, false);
    std::vector<std::string> found;
    if (reply.type != RedisReply::Type::kArray) {
        return found;
    }
    for (const auto& child : reply.array_values) {
        found.push_back(child.string_value);
    }
    return found;
}

std::string RedisClient::namespaced(const std::string& key) const {
    return key_prefix_ + key;
}

std::string RedisClient::strip_prefix(std::string_view key) const {
    if (!key_prefix_.empty() && key.substr(0, key_prefix_.size()) == key_prefix_) {
        return std::string(key.substr(key_prefix_.size()));
    }
    return std::string(key);
}

bool RedisClient::connect_locked() {
    if (fd_ >= 0) {
        return true;
    }

    fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ < 0) {
        return false;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port_);
    if (inet_pton(AF_INET, host_.c_str(), &address.sin_addr) != 1) {
        close_locked();
        return false;
    }

    if (connect(fd_, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        close_locked();
        return false;
    }
    return true;
}

void RedisClient::close_locked() {
    if (fd_ >= 0) {
        close(fd_);
        fd_ = -1;
    }
}

bool RedisClient::send_all_locked(std::string_view data) {
    const char* buffer = data.data();
    std::size_t remaining = data.size();
    while (remaining > 0) {
        const ssize_t sent = send(fd_, buffer, remaining, MSG_NOSIGNAL);
        if (sent <= 0) {
            return false;
        }
        buffer += sent;
        remaining -= static_cast<std::size_t>(sent);
    }
    return true;
}

RedisReply RedisClient::read_reply_locked() {
    const std::string line = read_line_locked();
    if (line.empty()) {
        throw std::runtime_error("empty redis reply");
    }

    RedisReply reply;
    switch (line[0]) {
        case '+':
            reply.type = RedisReply::Type::kSimpleString;
            reply.string_value = line.substr(1);
            return reply;
        case '-':
            reply.type = RedisReply::Type::kError;
            reply.string_value = line.substr(1);
            throw std::runtime_error("redis error: " + reply.string_value);
        case ':':
            reply.type = RedisReply::Type::kInteger;
            reply.integer_value = std::stoll(line.substr(1));
            return reply;
        case '$': {
            const std::int64_t length = std::stoll(line.substr(1));
            if (length < 0) {
                reply.type = RedisReply::Type::kNull;
                return reply;
            }
            return read_bulk_locked(length);
        }
        case '*': {
            const std::int64_t count = std::stoll(line.substr(1));
            if (count < 0) {
                reply.type = RedisReply::Type::kNull;
                return reply;
            }
            reply.type = RedisReply::Type::kArray;
            reply.array_values.reserve(static_cast<std::size_t>(count));
            for (std::int64_t i = 0; i < count; ++i) {
                reply.array_values.push_back(read_reply_locked());
            }
            return reply;
        }
        default:
            throw std::runtime_error("unknown redis reply prefix");
    }
}

RedisReply RedisClient::read_bulk_locked(std::int64_t length) {
    RedisReply reply;
    reply.type = RedisReply::Type::kBulkString;
    reply.string_value = read_exact_locked(static_cast<std::size_t>(length));
    (void)read_exact_locked(2);
    return reply;
}

std::string RedisClient::read_exact_locked(std::size_t bytes) {
    std::string buffer(bytes, '\0');
    std::size_t read_total = 0;
    while (read_total < bytes) {
        const ssize_t received = recv(fd_, buffer.data() + read_total, bytes - read_total, 0);
        if (received <= 0) {
            throw std::runtime_error("redis recv failed");
        }
        read_total += static_cast<std::size_t>(received);
    }
    return buffer;
}

std::string RedisClient::read_line_locked() {
    std::string line;
    char ch = '\0';
    while (true) {
        const ssize_t received = recv(fd_, &ch, 1, 0);
        if (received <= 0) {
            throw std::runtime_error("redis recv line failed");
        }
        if (ch == '\r') {
            const ssize_t newline = recv(fd_, &ch, 1, 0);
            if (newline <= 0 || ch != '\n') {
                throw std::runtime_error("redis malformed line ending");
            }
            break;
        }
        line.push_back(ch);
    }
    return line;
}

RedisReply RedisClient::command_locked(const std::vector<std::string>& args, bool prefix_first_key) {
    if (!connect_locked()) {
        throw std::runtime_error("redis connect failed");
    }

    std::vector<std::string> final_args = args;
    if (prefix_first_key && final_args.size() >= 2) {
        final_args[1] = namespaced(final_args[1]);
    }

    std::string encoded;
    encoded.append("*" + std::to_string(final_args.size()) + "\r\n");
    for (const auto& arg : final_args) {
        encoded.append("$" + std::to_string(arg.size()) + "\r\n");
        encoded.append(arg);
        encoded.append("\r\n");
    }

    if (!send_all_locked(encoded)) {
        close_locked();
        if (!connect_locked() || !send_all_locked(encoded)) {
            throw std::runtime_error("redis send failed");
        }
    }
    return read_reply_locked();
}

RedisReply RedisClient::command(const std::vector<std::string>& args, bool prefix_first_key) {
    std::lock_guard<std::mutex> lock(mutex_);
    return command_locked(args, prefix_first_key);
}

}  // namespace mmo::common::redis_client
