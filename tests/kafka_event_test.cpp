#include <chrono>
#include <fstream>
#include <iostream>
#include <string>
#include <unistd.h>

#include "chat/chat_service.h"
#include "chat/mail_service.h"
#include "common/config/config_manager.h"
#include "common/kafka_client/kafka_client.h"
#include "common/mysql_client/mysql_client.h"
#include "common/redis_client/redis_client.h"
#include "common/storage/event_bus.h"
#include "common/util/snowflake.h"

namespace {

void expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "kafka_event_test failed: " << message << '\n';
        std::exit(1);
    }
}

template <typename Predicate>
bool wait_until(Predicate&& predicate, int timeout_ms) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (predicate()) {
            return true;
        }
        usleep(50 * 1000);
    }
    return predicate();
}

}  // namespace

int main() {
    const std::string suffix = std::to_string(static_cast<long long>(::getpid()));
    const std::string config_path = "/tmp/mmo_kafka_event_" + suffix + ".lua";
    const std::string topic_prefix = "test.kafka_event." + suffix + ".";
    {
        std::ofstream config_file(config_path);
        config_file << "return {\n";
        config_file << "  redis_prefix = \"test:kafka_event:" << suffix << ":\",\n";
        config_file << "  mysql_database = \"mmo_test_kafka_event_" << suffix << "\",\n";
        config_file << "  kafka_topic_prefix = \"" << topic_prefix << "\",\n";
        config_file << "}\n";
    }

    mmo::common::config::ConfigManager config_manager(config_path);
    expect(config_manager.load(), "config load failed");
    const auto config = config_manager.match_config();

    mmo::common::redis_client::RedisClient redis(
        config.redis_host,
        static_cast<std::uint16_t>(config.redis_port),
        config.redis_prefix);
    expect(redis.ping(), "redis ping failed");
    redis.clear_namespace();

    mmo::common::mysql_client::MySqlClient mysql(
        config.mysql_host,
        static_cast<std::uint16_t>(config.mysql_port),
        config.mysql_user,
        config.mysql_password,
        config.mysql_database,
        config.mysql_container);
    expect(mysql.ping(), "mysql ping failed: " + mysql.last_error());
    mysql.initialize_schema();
    mysql.clear_data();

    mmo::common::kafka_client::KafkaClient kafka(
        config.kafka_bootstrap_servers,
        config.kafka_container,
        config.kafka_topic_prefix);
    expect(kafka.ping(), "kafka ping failed: " + kafka.last_error());
    expect(kafka.initialize_topics(), "kafka topic init failed: " + kafka.last_error());

    mmo::common::storage::EventBus event_bus(kafka);
    mmo::common::util::SnowflakeIdGenerator chat_ids(4, 1);
    mmo::common::util::SnowflakeIdGenerator mail_ids(4, 2);
    mmo::chat::ChatService chat_service(event_bus, chat_ids, mysql, redis);
    mmo::chat::MailService mail_service(event_bus, mail_ids, mysql);

    const auto world_msg_id = chat_service.send_world(10001, "hello-world");
    const auto room_msg_id = chat_service.send_room(10001, 9001, "hello-room");
    const auto private_msg_id = chat_service.send_private(10001, 10002, "hello-private");
    const auto mail_id = mail_service.send_mail(10002, mmo::chat::MailType::kFriendNotice, "KafkaMail", "mail-body");

    expect(
        wait_until(
            [&chat_service, world_msg_id]() {
                const auto world_messages = chat_service.list_world(10);
                return !world_messages.empty() && world_messages.back().msg_id == world_msg_id;
            },
            6000),
        "world message id mismatch");

    expect(
        wait_until(
            [&chat_service, room_msg_id]() {
                const auto room_messages = chat_service.list_room(9001, 10);
                return !room_messages.empty() && room_messages.back().msg_id == room_msg_id;
            },
            6000),
        "room message id mismatch");

    expect(
        wait_until(
            [&chat_service, private_msg_id]() {
                const auto private_messages = chat_service.list_private(10002, 10);
                return !private_messages.empty() && private_messages.back().msg_id == private_msg_id;
            },
            6000),
        "private message id mismatch");

    expect(
        wait_until(
            [&mail_service, mail_id]() {
                const auto mails = mail_service.list_mail(10002);
                return !mails.empty() && mails.back().mail_id == mail_id;
            },
            6000),
        "mail id mismatch");

    const auto kafka_private =
        kafka.consume_one(mmo::common::storage::Topic::kChatPrivate, "kafka-event-private-" + suffix, true, 5000);
    expect(kafka_private.has_value(), "private kafka event missing");
    expect(kafka_private->actor_uid == 10001, "private kafka actor mismatch");
    expect(kafka_private->payload.at("content") == "hello-private", "private kafka payload mismatch");

    const auto kafka_mail =
        kafka.consume_one(mmo::common::storage::Topic::kMailNotify, "kafka-event-mail-" + suffix, true, 5000);
    expect(kafka_mail.has_value(), "mail kafka event missing");
    expect(kafka_mail->payload.at("title") == "KafkaMail", "mail kafka payload mismatch");

    event_bus.stop();
    redis.clear_namespace();
    mysql.clear_data();
    (void)kafka.delete_topics();
    return 0;
}
