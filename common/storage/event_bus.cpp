#include "common/storage/event_bus.h"

namespace mmo::common::storage {

EventBus::EventBus(common::kafka_client::KafkaClient& kafka_client) : kafka_client_(kafka_client) {
    worker_ = std::thread([this]() { worker_loop(); });
}

EventBus::~EventBus() {
    stop();
}

void EventBus::publish(Event event) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return;
        }
        queue_.push_back(std::move(event));
    }
    cv_.notify_one();
}

void EventBus::subscribe(Topic topic, Handler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    subscribers_[topic].push_back(std::move(handler));
}

void EventBus::stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) {
            return;
        }
        stopping_ = true;
    }
    cv_.notify_all();
    if (worker_.joinable()) {
        worker_.join();
    }
}

void EventBus::worker_loop() {
    while (true) {
        Event event;
        std::vector<Handler> handlers;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this]() { return stopping_ || !queue_.empty(); });
            if (stopping_ && queue_.empty()) {
                return;
            }
            event = std::move(queue_.front());
            queue_.pop_front();
            const auto iter = subscribers_.find(event.topic);
            if (iter != subscribers_.end()) {
                handlers = iter->second;
            }
        }

        if (!kafka_client_.publish(event)) {
            continue;
        }
        for (const auto& handler : handlers) {
            if (handler) {
                handler(event);
            }
        }
    }
}

}  // namespace mmo::common::storage
