#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "common/storage/event.h"

namespace mmo::common::kafka_client {

class KafkaClient {
public:
    KafkaClient(std::string bootstrap_servers, std::string docker_container, std::string topic_prefix);

    bool ping();
    bool initialize_topics();
    bool delete_topics();
    bool publish(const storage::Event& event);
    [[nodiscard]] std::optional<storage::Event> consume_one(
        storage::Topic topic,
        const std::string& consumer_group,
        bool from_beginning,
        int timeout_ms) const;
    [[nodiscard]] std::string qualified_topic(storage::Topic topic) const;
    [[nodiscard]] std::string last_error() const;

private:
    [[nodiscard]] bool run_command(const std::string& command, bool quiet) const;
    [[nodiscard]] std::string serialize_event_value(const storage::Event& event) const;
    [[nodiscard]] std::optional<storage::Event> deserialize_event_value(
        storage::Topic topic,
        const std::string& message) const;
    [[nodiscard]] std::string hex_encode(const std::string& value) const;
    [[nodiscard]] std::optional<std::string> hex_decode(const std::string& value) const;
    [[nodiscard]] std::string shell_escape_double_quotes(const std::string& value) const;
    void set_last_error(std::string message) const;

    std::string bootstrap_servers_;
    std::string docker_container_;
    std::string topic_prefix_;
    mutable std::string last_error_;
};

}  // namespace mmo::common::kafka_client
