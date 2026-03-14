#include "gateway/router.h"

#include <exception>

#include "common/protocol/payload.h"

namespace mmo::gateway {

namespace {

std::vector<common::protocol::Message> make_error_response(std::uint32_t sequence, int code, const std::string& message) {
    common::protocol::Payload payload{
        {"code", std::to_string(code)},
        {"message", message},
    };
    return {
        common::protocol::make_message(
            common::protocol::CommandId::kErrorResp,
            sequence,
            common::protocol::serialize_payload(payload))
    };
}

}  // namespace

void Router::register_handler(common::protocol::CommandId cmd, RequestHandler handler) {
    std::lock_guard<std::mutex> lock(mutex_);
    handlers_[cmd] = std::move(handler);
}

std::vector<common::protocol::Message> Router::dispatch(
    const ConnectionContext& context,
    const common::protocol::Message& request) const {
    RequestHandler handler;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto iter = handlers_.find(request.header.cmd);
        if (iter != handlers_.end()) {
            handler = iter->second;
        }
    }

    if (!handler) {
        return make_error_response(request.header.sequence, 404, "unknown command");
    }

    try {
        return handler(context, request);
    } catch (const std::exception&) {
        return make_error_response(request.header.sequence, 500, "internal server error");
    } catch (...) {
        return make_error_response(request.header.sequence, 500, "internal server error");
    }
}

}  // namespace mmo::gateway
