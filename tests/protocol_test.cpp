#include <cstdint>
#include <iostream>
#include <string>

#include "common/protocol/message.h"
#include "common/protocol/payload.h"

namespace {

void expect(bool condition, const std::string& message) {
    if (!condition) {
        std::cerr << "protocol_test failed: " << message << '\n';
        std::exit(1);
    }
}

}  // namespace

int main() {
    const mmo::common::protocol::Payload payload{
        {"uid", "10001"},
        {"token", "abc=123"},
        {"note", "hello\\world"},
    };

    std::string encoded_body = mmo::common::protocol::serialize_payload(payload);
    std::string frame = mmo::common::protocol::MessageCodec::encode(
        mmo::common::protocol::CommandId::kLoginReq,
        42,
        encoded_body);

    auto roundtrip_payload = mmo::common::protocol::parse_payload(encoded_body);
    expect(roundtrip_payload["uid"] == "10001", "payload uid mismatch");
    expect(roundtrip_payload["token"] == "abc=123", "payload escape mismatch");

    auto decode_result = mmo::common::protocol::MessageCodec::decode_one(frame);
    expect(decode_result.status == mmo::common::protocol::DecodeStatus::kOk, "decode should succeed");
    expect(decode_result.message.has_value(), "message should exist");
    expect(decode_result.message->header.sequence == 42, "sequence mismatch");
    expect(decode_result.message->header.cmd == mmo::common::protocol::CommandId::kLoginReq, "command mismatch");
    expect(decode_result.message->body == encoded_body, "body mismatch");
    expect(frame.empty(), "buffer should be fully consumed");

    return 0;
}
