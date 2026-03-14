#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/protocol/message.h"

namespace mmo::gateway {

struct ConnectionContext {
    int connection_id = -1;
    std::string ip;
    std::optional<std::uint64_t> uid;
};

using RequestHandler =
    std::function<std::vector<common::protocol::Message>(const ConnectionContext&, const common::protocol::Message&)>;

class Router {
public:
    void register_handler(common::protocol::CommandId cmd, RequestHandler handler);

    [[nodiscard]] std::vector<common::protocol::Message> dispatch(
        const ConnectionContext& context,
        const common::protocol::Message& request) const;

private:
    mutable std::mutex mutex_;
    std::unordered_map<common::protocol::CommandId, RequestHandler> handlers_;
};

}  // namespace mmo::gateway
