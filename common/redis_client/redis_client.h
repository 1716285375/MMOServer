#pragma once

#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace mmo::common::redis_client {

struct RedisReply {
    enum class Type {
        kSimpleString,
        kError,
        kInteger,
        kBulkString,
        kArray,
        kNull,
    };

    Type type = Type::kNull;
    std::string string_value;
    std::int64_t integer_value = 0;
    std::vector<RedisReply> array_values;
};

class RedisClient {
public:
    RedisClient(std::string host, std::uint16_t port, std::string key_prefix);
    ~RedisClient();

    RedisClient(const RedisClient&) = delete;
    RedisClient& operator=(const RedisClient&) = delete;

    bool ping();
    void clear_namespace();

    bool set_string(const std::string& key, const std::string& value, int expire_seconds = 0);
    [[nodiscard]] std::optional<std::string> get_string(const std::string& key);
    bool del(const std::string& key);
    bool expire(const std::string& key, int seconds);
    [[nodiscard]] bool exists(const std::string& key);

    bool hset(const std::string& key, const std::unordered_map<std::string, std::string>& field_values);
    bool hset(const std::string& key, const std::string& field, const std::string& value);
    [[nodiscard]] std::optional<std::string> hget(const std::string& key, const std::string& field);
    [[nodiscard]] std::unordered_map<std::string, std::string> hgetall(const std::string& key);
    bool hdel(const std::string& key, const std::string& field);

    bool zadd(const std::string& key, double score, const std::string& member);
    bool zrem(const std::string& key, const std::string& member);
    [[nodiscard]] std::vector<std::pair<std::string, double>> zrange_withscores(
        const std::string& key,
        std::int64_t start,
        std::int64_t stop,
        bool reverse = false);
    [[nodiscard]] std::size_t zcard(const std::string& key);
    [[nodiscard]] std::optional<std::size_t> zrevrank(const std::string& key, const std::string& member);
    [[nodiscard]] std::optional<double> zscore(const std::string& key, const std::string& member);

    bool sadd(const std::string& key, const std::string& member);
    bool srem(const std::string& key, const std::string& member);
    [[nodiscard]] std::vector<std::string> smembers(const std::string& key);
    bool rpush(const std::string& key, const std::string& value);
    bool ltrim(const std::string& key, std::int64_t start, std::int64_t stop);
    [[nodiscard]] std::vector<std::string> lrange(const std::string& key, std::int64_t start, std::int64_t stop);

    [[nodiscard]] std::vector<std::string> keys(const std::string& pattern);
    [[nodiscard]] std::string namespaced(const std::string& key) const;
    [[nodiscard]] std::string strip_prefix(std::string_view key) const;

private:
    bool connect_locked();
    void close_locked();
    bool send_all_locked(std::string_view data);
    [[nodiscard]] RedisReply read_reply_locked();
    [[nodiscard]] RedisReply read_bulk_locked(std::int64_t length);
    [[nodiscard]] std::string read_exact_locked(std::size_t bytes);
    [[nodiscard]] std::string read_line_locked();
    [[nodiscard]] RedisReply command_locked(const std::vector<std::string>& args, bool prefix_first_key);
    [[nodiscard]] RedisReply command(const std::vector<std::string>& args, bool prefix_first_key = true);

    std::string host_;
    std::uint16_t port_;
    std::string key_prefix_;
    int fd_ = -1;
    std::mutex mutex_;
};

}  // namespace mmo::common::redis_client
