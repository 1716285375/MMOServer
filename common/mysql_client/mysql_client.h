#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

namespace mmo::common::mysql_client {

struct QueryResult {
    std::vector<std::string> columns;
    std::vector<std::vector<std::string>> rows;
};

class MySqlClient {
public:
    MySqlClient(
        std::string host,
        std::uint16_t port,
        std::string user,
        std::string password,
        std::string database,
        std::string docker_container);
    ~MySqlClient();

    MySqlClient(const MySqlClient&) = delete;
    MySqlClient& operator=(const MySqlClient&) = delete;

    bool ping();
    void initialize_schema();
    void clear_data();

    bool execute(const std::string& sql);
    [[nodiscard]] QueryResult query(const std::string& sql);
    [[nodiscard]] std::string escape(const std::string& value);
    [[nodiscard]] std::string database() const;
    [[nodiscard]] std::string last_error() const;

private:
    bool connect_locked(bool with_database);
    void close_locked();
    bool docker_ping() const;
    bool docker_execute(const std::string& sql, bool with_database) const;
    [[nodiscard]] QueryResult docker_query(const std::string& sql) const;
    [[nodiscard]] std::string shell_escape_double_quotes(const std::string& value) const;
    [[nodiscard]] std::string basic_sql_escape(const std::string& value) const;

    std::string host_;
    std::uint16_t port_;
    std::string user_;
    std::string password_;
    std::string database_;
    std::string docker_container_;
    std::string last_error_;
    void* connection_ = nullptr;
    std::mutex mutex_;
    bool use_docker_cli_fallback_ = false;
};

}  // namespace mmo::common::mysql_client
