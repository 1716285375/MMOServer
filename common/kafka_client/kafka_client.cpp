#include "common/kafka_client/kafka_client.h"

#include <array>
#include <cstdio>
#include <cstdlib>
#include <sstream>

#include "common/protocol/payload.h"

namespace mmo::common::kafka_client {

namespace {

using storage::Topic;

constexpr Topic kTopics[] = {
    Topic::kChatWorld,
    Topic::kChatRoom,
    Topic::kChatPrivate,
    Topic::kMailNotify,
    Topic::kBehaviorLog,
};

std::optional<std::string> read_key(const protocol::Payload& payload, const std::string& key) {
    const auto value = protocol::get_string(payload, key);
    if (!value.has_value() || value->empty()) {
        return std::nullopt;
    }
    return value;
}

}  // namespace

KafkaClient::KafkaClient(std::string bootstrap_servers, std::string docker_container, std::string topic_prefix)
    : bootstrap_servers_(std::move(bootstrap_servers)),
      docker_container_(std::move(docker_container)),
      topic_prefix_(std::move(topic_prefix)) {}

bool KafkaClient::ping() {
    return run_command(
        "docker exec " + docker_container_ + " /opt/kafka/bin/kafka-topics.sh --bootstrap-server " +
            bootstrap_servers_ + " --list",
        true);
}

bool KafkaClient::initialize_topics() {
    for (Topic topic : kTopics) {
        if (!run_command(
                "docker exec " + docker_container_ + " /opt/kafka/bin/kafka-topics.sh --bootstrap-server " +
                    bootstrap_servers_ + " --create --if-not-exists --topic " + qualified_topic(topic) +
                    " --partitions 1 --replication-factor 1",
                true)) {
            return false;
        }
    }
    return true;
}

bool KafkaClient::delete_topics() {
    bool ok = true;
    for (Topic topic : kTopics) {
        ok = run_command(
                 "docker exec " + docker_container_ + " /opt/kafka/bin/kafka-topics.sh --bootstrap-server " +
                     bootstrap_servers_ + " --delete --if-exists --topic " + qualified_topic(topic),
                 true) &&
             ok;
    }
    return ok;
}

bool KafkaClient::publish(const storage::Event& event) {
    const std::string command =
        "docker exec -i " + docker_container_ + " /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server " +
        bootstrap_servers_ + " --topic " + qualified_topic(event.topic) +
        " --producer-property acks=all --property parse.key=true --property key.separator=: >/dev/null 2>&1";
    FILE* pipe = popen(command.c_str(), "w");
    if (pipe == nullptr) {
        set_last_error("failed to open kafka producer pipe");
        return false;
    }

    const std::string record_key = event.actor_uid != 0 ? std::to_string(event.actor_uid) : "0";
    const std::string record = record_key + ":" + serialize_event_value(event) + "\n";
    const std::size_t written = fwrite(record.data(), 1, record.size(), pipe);
    const int status = pclose(pipe);
    if (written != record.size() || status != 0) {
        set_last_error("kafka producer command failed");
        return false;
    }

    last_error_.clear();
    return true;
}

std::optional<storage::Event> KafkaClient::consume_one(
    storage::Topic topic,
    const std::string& consumer_group,
    bool from_beginning,
    int timeout_ms) const {
    std::string command =
        "docker exec " + docker_container_ + " /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server " +
        bootstrap_servers_ + " --topic " + qualified_topic(topic) + " --group " + consumer_group +
        " --max-messages 1 --timeout-ms " + std::to_string(timeout_ms) +
        " --property print.key=true --property key.separator=:";
    if (from_beginning) {
        command += " --consumer-property auto.offset.reset=earliest";
    }
    command += " 2>/dev/null";

    std::array<char, 512> buffer{};
    std::string output;
    FILE* pipe = popen(command.c_str(), "r");
    if (pipe == nullptr) {
        return std::nullopt;
    }
    while (fgets(buffer.data(), static_cast<int>(buffer.size()), pipe) != nullptr) {
        output.append(buffer.data());
    }
    (void)pclose(pipe);

    if (!output.empty() && output.back() == '\n') {
        output.pop_back();
    }
    if (output.empty()) {
        return std::nullopt;
    }

    const std::size_t separator = output.find(':');
    const std::string payload = separator == std::string::npos ? output : output.substr(separator + 1);
    return deserialize_event_value(topic, payload);
}

std::string KafkaClient::qualified_topic(storage::Topic topic) const {
    return topic_prefix_ + storage::topic_name(topic);
}

std::string KafkaClient::last_error() const {
    return last_error_;
}

bool KafkaClient::run_command(const std::string& command, bool quiet) const {
    std::string final_command = command;
    if (quiet) {
        final_command += " >/dev/null 2>&1";
    }
    const bool ok = std::system(final_command.c_str()) == 0;
    if (!ok) {
        set_last_error("command failed: " + command);
    } else {
        last_error_.clear();
    }
    return ok;
}

std::string KafkaClient::serialize_event_value(const storage::Event& event) const {
    return "actor_uid=" + std::to_string(event.actor_uid) + "|key_hex=" + hex_encode(event.key) + "|payload_hex=" +
           hex_encode(protocol::serialize_payload(event.payload));
}

std::optional<storage::Event> KafkaClient::deserialize_event_value(storage::Topic topic, const std::string& message) const {
    protocol::Payload fields;
    std::string part;
    std::istringstream stream(message);
    while (std::getline(stream, part, '|')) {
        const std::size_t equals = part.find('=');
        if (equals == std::string::npos) {
            continue;
        }
        fields[part.substr(0, equals)] = part.substr(equals + 1);
    }

    const auto actor_uid = protocol::get_u64(fields, "actor_uid").value_or(0);
    const auto key_hex = read_key(fields, "key_hex");
    const auto payload_hex = read_key(fields, "payload_hex");
    if (!key_hex.has_value() || !payload_hex.has_value()) {
        return std::nullopt;
    }

    const auto decoded_key = hex_decode(*key_hex);
    const auto decoded_payload = hex_decode(*payload_hex);
    if (!decoded_key.has_value() || !decoded_payload.has_value()) {
        return std::nullopt;
    }

    return storage::Event{
        topic,
        actor_uid,
        *decoded_key,
        protocol::parse_payload(*decoded_payload),
    };
}

std::string KafkaClient::hex_encode(const std::string& value) const {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string output;
    output.reserve(value.size() * 2);
    for (unsigned char ch : value) {
        output.push_back(kHex[(ch >> 4U) & 0x0F]);
        output.push_back(kHex[ch & 0x0F]);
    }
    return output;
}

std::optional<std::string> KafkaClient::hex_decode(const std::string& value) const {
    if (value.size() % 2 != 0) {
        return std::nullopt;
    }

    auto decode_nibble = [](char ch) -> int {
        if (ch >= '0' && ch <= '9') {
            return ch - '0';
        }
        if (ch >= 'a' && ch <= 'f') {
            return 10 + (ch - 'a');
        }
        if (ch >= 'A' && ch <= 'F') {
            return 10 + (ch - 'A');
        }
        return -1;
    };

    std::string output;
    output.reserve(value.size() / 2);
    for (std::size_t i = 0; i < value.size(); i += 2) {
        const int hi = decode_nibble(value[i]);
        const int lo = decode_nibble(value[i + 1]);
        if (hi < 0 || lo < 0) {
            return std::nullopt;
        }
        output.push_back(static_cast<char>((hi << 4U) | lo));
    }
    return output;
}

std::string KafkaClient::shell_escape_double_quotes(const std::string& value) const {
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

void KafkaClient::set_last_error(std::string message) const {
    last_error_ = std::move(message);
}

}  // namespace mmo::common::kafka_client
