#include "common/mysql_client/mysql_client.h"

#include <array>
#include <cstdio>
#include <sstream>
#include <stdexcept>

extern "C" {
struct st_mysql;
struct st_mysql_res;
using MYSQL = st_mysql;
using MYSQL_RES = st_mysql_res;
using MYSQL_ROW = char**;

MYSQL* mysql_init(MYSQL*);
MYSQL* mysql_real_connect(
    MYSQL*,
    const char*,
    const char*,
    const char*,
    const char*,
    unsigned int,
    const char*,
    unsigned long);
void mysql_close(MYSQL*);
int mysql_query(MYSQL*, const char*);
MYSQL_RES* mysql_store_result(MYSQL*);
MYSQL_ROW mysql_fetch_row(MYSQL_RES*);
unsigned long* mysql_fetch_lengths(MYSQL_RES*);
unsigned int mysql_num_fields(MYSQL_RES*);
void mysql_free_result(MYSQL_RES*);
const char* mysql_error(MYSQL*);
unsigned long mysql_real_escape_string(MYSQL*, char*, const char*, unsigned long);
int mysql_set_character_set(MYSQL*, const char*);
}

namespace mmo::common::mysql_client {

namespace {

MYSQL* as_mysql(void* connection) {
    return static_cast<MYSQL*>(connection);
}

const char* mysql_error_or_default(MYSQL* connection) {
    const char* message = mysql_error(connection);
    return message != nullptr ? message : "unknown mysql error";
}

}  // namespace

MySqlClient::MySqlClient(
    std::string host,
    std::uint16_t port,
    std::string user,
    std::string password,
    std::string database,
    std::string docker_container)
    : host_(std::move(host)),
      port_(port),
      user_(std::move(user)),
      password_(std::move(password)),
      database_(std::move(database)),
      docker_container_(std::move(docker_container)) {}

MySqlClient::~MySqlClient() {
    std::lock_guard<std::mutex> lock(mutex_);
    close_locked();
}

bool MySqlClient::ping() {
    try {
        std::lock_guard<std::mutex> lock(mutex_);
        if (connect_locked(false)) {
            use_docker_cli_fallback_ = false;
            return true;
        }
        use_docker_cli_fallback_ = docker_ping();
        if (!use_docker_cli_fallback_ && last_error_.empty()) {
            last_error_ = "native mysql and docker mysql both unavailable";
        }
        return use_docker_cli_fallback_;
    } catch (...) {
        return false;
    }
}

void MySqlClient::initialize_schema() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!connect_locked(false)) {
        if (!docker_ping()) {
            throw std::runtime_error(last_error_.empty() ? "mysql connect failed" : last_error_);
        }
        use_docker_cli_fallback_ = true;
    } else {
        use_docker_cli_fallback_ = false;
    }

    if (use_docker_cli_fallback_) {
        if (!docker_execute("CREATE DATABASE IF NOT EXISTS `" + database_ + "`", false)) {
            throw std::runtime_error(last_error_);
        }
        const char* schema_sql[] = {
            "CREATE TABLE IF NOT EXISTS t_friend ("
            "uid BIGINT NOT NULL,"
            "friend_uid BIGINT NOT NULL,"
            "status TINYINT NOT NULL,"
            "initiator_uid BIGINT NOT NULL,"
            "created_at BIGINT NOT NULL,"
            "updated_at BIGINT NOT NULL,"
            "PRIMARY KEY(uid, friend_uid))",
            "CREATE TABLE IF NOT EXISTS t_chat_private ("
            "msg_id BIGINT PRIMARY KEY,"
            "from_uid BIGINT NOT NULL,"
            "to_uid BIGINT NOT NULL,"
            "content TEXT NOT NULL,"
            "created_at BIGINT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS t_chat_world ("
            "msg_id BIGINT PRIMARY KEY,"
            "from_uid BIGINT NOT NULL,"
            "content TEXT NOT NULL,"
            "created_at BIGINT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS t_mail ("
            "mail_id BIGINT PRIMARY KEY,"
            "to_uid BIGINT NOT NULL,"
            "type TINYINT NOT NULL,"
            "title VARCHAR(128) NOT NULL,"
            "content TEXT NOT NULL,"
            "status TINYINT NOT NULL,"
            "expire_at BIGINT NOT NULL,"
            "created_at BIGINT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS t_room_record ("
            "room_id BIGINT PRIMARY KEY,"
            "mode VARCHAR(16) NOT NULL,"
            "players_json TEXT NOT NULL,"
            "result_json TEXT NOT NULL,"
            "status VARCHAR(16) NOT NULL,"
            "started_at BIGINT NOT NULL,"
            "ended_at BIGINT NOT NULL)",
        };
        for (const char* sql : schema_sql) {
            if (!docker_execute(sql, true)) {
                throw std::runtime_error(last_error_);
            }
        }
        return;
    }

    if (mysql_query(as_mysql(connection_), ("CREATE DATABASE IF NOT EXISTS `" + database_ + "`").c_str()) != 0) {
        throw std::runtime_error(mysql_error_or_default(as_mysql(connection_)));
    }
    close_locked();

    if (!connect_locked(true)) {
        throw std::runtime_error("mysql connect with database failed");
    }

    const char* schema_sql[] = {
        "CREATE TABLE IF NOT EXISTS t_friend ("
        "uid BIGINT NOT NULL,"
        "friend_uid BIGINT NOT NULL,"
        "status TINYINT NOT NULL,"
        "initiator_uid BIGINT NOT NULL,"
        "created_at BIGINT NOT NULL,"
        "updated_at BIGINT NOT NULL,"
        "PRIMARY KEY(uid, friend_uid))",
        "CREATE TABLE IF NOT EXISTS t_chat_private ("
        "msg_id BIGINT PRIMARY KEY,"
        "from_uid BIGINT NOT NULL,"
        "to_uid BIGINT NOT NULL,"
        "content TEXT NOT NULL,"
        "created_at BIGINT NOT NULL)",
        "CREATE TABLE IF NOT EXISTS t_chat_world ("
        "msg_id BIGINT PRIMARY KEY,"
        "from_uid BIGINT NOT NULL,"
        "content TEXT NOT NULL,"
        "created_at BIGINT NOT NULL)",
        "CREATE TABLE IF NOT EXISTS t_mail ("
        "mail_id BIGINT PRIMARY KEY,"
        "to_uid BIGINT NOT NULL,"
        "type TINYINT NOT NULL,"
        "title VARCHAR(128) NOT NULL,"
        "content TEXT NOT NULL,"
        "status TINYINT NOT NULL,"
        "expire_at BIGINT NOT NULL,"
        "created_at BIGINT NOT NULL)",
        "CREATE TABLE IF NOT EXISTS t_room_record ("
        "room_id BIGINT PRIMARY KEY,"
        "mode VARCHAR(16) NOT NULL,"
        "players_json TEXT NOT NULL,"
        "result_json TEXT NOT NULL,"
        "status VARCHAR(16) NOT NULL,"
        "started_at BIGINT NOT NULL,"
        "ended_at BIGINT NOT NULL)",
    };

    for (const char* sql : schema_sql) {
        if (mysql_query(as_mysql(connection_), sql) != 0) {
            throw std::runtime_error(mysql_error_or_default(as_mysql(connection_)));
        }
    }
}

void MySqlClient::clear_data() {
    (void)execute("DELETE FROM t_friend");
    (void)execute("DELETE FROM t_chat_private");
    (void)execute("DELETE FROM t_chat_world");
    (void)execute("DELETE FROM t_mail");
    (void)execute("DELETE FROM t_room_record");
}

bool MySqlClient::execute(const std::string& sql) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (use_docker_cli_fallback_) {
        return docker_execute(sql, true);
    }
    if (!connect_locked(true)) {
        if (docker_ping()) {
            use_docker_cli_fallback_ = true;
            return docker_execute(sql, true);
        }
        return false;
    }
    if (mysql_query(as_mysql(connection_), sql.c_str()) != 0) {
        last_error_ = mysql_error_or_default(as_mysql(connection_));
        return false;
    }
    last_error_.clear();
    return true;
}

QueryResult MySqlClient::query(const std::string& sql) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (use_docker_cli_fallback_) {
        return docker_query(sql);
    }
    if (!connect_locked(true)) {
        if (docker_ping()) {
            use_docker_cli_fallback_ = true;
            return docker_query(sql);
        }
        throw std::runtime_error("mysql connect failed");
    }
    if (mysql_query(as_mysql(connection_), sql.c_str()) != 0) {
        last_error_ = mysql_error_or_default(as_mysql(connection_));
        throw std::runtime_error(last_error_);
    }

    QueryResult result;
    MYSQL_RES* raw_result = mysql_store_result(as_mysql(connection_));
    if (raw_result == nullptr) {
        return result;
    }

    const unsigned int field_count = mysql_num_fields(raw_result);
    while (true) {
        MYSQL_ROW row = mysql_fetch_row(raw_result);
        if (row == nullptr) {
            break;
        }
        unsigned long* lengths = mysql_fetch_lengths(raw_result);
        std::vector<std::string> values;
        values.reserve(field_count);
        for (unsigned int i = 0; i < field_count; ++i) {
            if (row[i] == nullptr) {
                values.emplace_back();
            } else {
                values.emplace_back(row[i], lengths[i]);
            }
        }
        result.rows.push_back(std::move(values));
    }

    mysql_free_result(raw_result);
    return result;
}

std::string MySqlClient::escape(const std::string& value) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (use_docker_cli_fallback_) {
        return basic_sql_escape(value);
    }
    if (!connect_locked(true)) {
        if (docker_ping()) {
            use_docker_cli_fallback_ = true;
            return basic_sql_escape(value);
        }
        throw std::runtime_error("mysql connect failed");
    }
    std::string output(value.size() * 2 + 1, '\0');
    const auto escaped_length = mysql_real_escape_string(
        as_mysql(connection_),
        output.data(),
        value.c_str(),
        static_cast<unsigned long>(value.size()));
    output.resize(escaped_length);
    return output;
}

std::string MySqlClient::database() const {
    return database_;
}

std::string MySqlClient::last_error() const {
    return last_error_;
}

bool MySqlClient::connect_locked(bool with_database) {
    if (connection_ != nullptr) {
        return true;
    }

    MYSQL* mysql = mysql_init(nullptr);
    if (mysql == nullptr) {
        return false;
    }

    if (mysql_real_connect(
            mysql,
            host_.c_str(),
            user_.c_str(),
            password_.c_str(),
            with_database ? database_.c_str() : nullptr,
            port_,
            nullptr,
            0) == nullptr) {
        last_error_ = mysql_error_or_default(mysql);
        mysql_close(mysql);
        return false;
    }

    (void)mysql_set_character_set(mysql, "utf8mb4");
    connection_ = mysql;
    last_error_.clear();
    return true;
}

void MySqlClient::close_locked() {
    if (connection_ != nullptr) {
        mysql_close(as_mysql(connection_));
        connection_ = nullptr;
    }
}

bool MySqlClient::docker_ping() const {
    const std::string command =
        "docker exec " + docker_container_ + " mysql -u" + user_ + " -p" + password_ + " -e \"SELECT 1\" >/dev/null 2>&1";
    return std::system(command.c_str()) == 0;
}

bool MySqlClient::docker_execute(const std::string& sql, bool with_database) const {
    std::string command =
        "docker exec " + docker_container_ + " mysql -u" + user_ + " -p" + password_;
    if (with_database) {
        command += " -D " + database_;
    }
    command += " -e \"" + shell_escape_double_quotes(sql) + "\" >/dev/null 2>&1";
    return std::system(command.c_str()) == 0;
}

QueryResult MySqlClient::docker_query(const std::string& sql) const {
    QueryResult result;
    std::string command =
        "docker exec " + docker_container_ + " mysql -u" + user_ + " -p" + password_ + " -D " + database_ +
        " --batch --raw --skip-column-names -e \"" + shell_escape_double_quotes(sql) + "\"";

    std::array<char, 256> buffer{};
    std::string output;
    FILE* pipe = popen(command.c_str(), "r");
    if (pipe == nullptr) {
        throw std::runtime_error("failed to run docker mysql query");
    }
    while (fgets(buffer.data(), static_cast<int>(buffer.size()), pipe) != nullptr) {
        output.append(buffer.data());
    }
    const int status = pclose(pipe);
    if (status != 0) {
        throw std::runtime_error("docker mysql query failed");
    }

    std::istringstream stream(output);
    std::string line;
    while (std::getline(stream, line)) {
        if (!line.empty() && line.back() == '\r') {
            line.pop_back();
        }
        std::vector<std::string> row;
        std::string field;
        std::istringstream line_stream(line);
        while (std::getline(line_stream, field, '\t')) {
            row.push_back(field);
        }
        result.rows.push_back(std::move(row));
    }
    return result;
}

std::string MySqlClient::shell_escape_double_quotes(const std::string& value) const {
    std::string output;
    output.reserve(value.size() * 2);
    for (char ch : value) {
        if (ch == '\\' || ch == '"' || ch == '$' || ch == '`') {
            output.push_back('\\');
        }
        output.push_back(ch);
    }
    return output;
}

std::string MySqlClient::basic_sql_escape(const std::string& value) const {
    std::string output;
    output.reserve(value.size() * 2);
    for (char ch : value) {
        if (ch == '\\' || ch == '\'') {
            output.push_back('\\');
        }
        output.push_back(ch);
    }
    return output;
}

}  // namespace mmo::common::mysql_client
