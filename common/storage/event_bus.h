#pragma once

#include <condition_variable>
#include <deque>
#include <functional>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

#include "common/kafka_client/kafka_client.h"
#include "common/storage/event.h"

namespace mmo::common::storage {

class EventBus {
public:
    using Handler = std::function<void(const Event&)>;

    explicit EventBus(common::kafka_client::KafkaClient& kafka_client);
    ~EventBus();

    EventBus(const EventBus&) = delete;
    EventBus& operator=(const EventBus&) = delete;

    void publish(Event event);
    void subscribe(Topic topic, Handler handler);
    void stop();

private:
    void worker_loop();

    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<Event> queue_;
    std::map<Topic, std::vector<Handler>> subscribers_;
    common::kafka_client::KafkaClient& kafka_client_;
    bool stopping_ = false;
    std::thread worker_;
};

}  // namespace mmo::common::storage
