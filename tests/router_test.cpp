#include <iostream>
#include <stdexcept>
#include <string>

#include "common/protocol/message.h"
#include "common/protocol/payload.h"
#include "gateway/router.h"

namespace {

void expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "router_test failed: " << message << '\n';
        std::exit(1);
    }
}

}  // namespace

int main() {
    mmo::gateway::Router router;
    const mmo::gateway::ConnectionContext context{7, "127.0.0.1", std::nullopt};
    const auto request = mmo::common::protocol::make_message(
        mmo::common::protocol::CommandId::kLoginReq,
        99,
        mmo::common::protocol::serialize_payload({{"uid", "10001"}}));

    const auto missing_handler_responses = router.dispatch(context, request);
    expect(missing_handler_responses.size() == 1, "missing handler should return one message");
    expect(
        missing_handler_responses.front().header.cmd == mmo::common::protocol::CommandId::kErrorResp,
        "missing handler should return error response");
    const auto missing_handler_payload = mmo::common::protocol::parse_payload(missing_handler_responses.front().body);
    expect(missing_handler_payload.at("code") == "404", "missing handler code mismatch");

    router.register_handler(
        mmo::common::protocol::CommandId::kLoginReq,
        [](const mmo::gateway::ConnectionContext&, const mmo::common::protocol::Message&)
            -> std::vector<mmo::common::protocol::Message> {
            throw std::runtime_error("boom");
        });

    const auto exception_responses = router.dispatch(context, request);
    expect(exception_responses.size() == 1, "exception handler should return one message");
    expect(
        exception_responses.front().header.cmd == mmo::common::protocol::CommandId::kErrorResp,
        "exception handler should return error response");
    expect(exception_responses.front().header.sequence == 99, "exception response sequence mismatch");

    const auto exception_payload = mmo::common::protocol::parse_payload(exception_responses.front().body);
    expect(exception_payload.at("code") == "500", "exception code mismatch");
    expect(exception_payload.at("message") == "internal server error", "exception message mismatch");
    return 0;
}
