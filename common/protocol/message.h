#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace mmo::common::protocol {

constexpr std::uint16_t kMagic = 0xCAFE;
constexpr std::uint8_t kVersion = 1;
constexpr std::size_t kHeaderSize = 17;
constexpr std::uint32_t kMaxBodyLen = 64 * 1024;

enum class CommandId : std::uint16_t {
    kLoginReq = 1001,
    kLoginResp = 1002,
    kHeartbeatReq = 1003,
    kHeartbeatResp = 1004,
    kMatchJoinReq = 2001,
    kMatchJoinResp = 2002,
    kMatchCancelReq = 2003,
    kMatchCancelResp = 2004,
    kMatchSuccessPush = 2005,
    kFriendApplyReq = 3001,
    kFriendApplyResp = 3002,
    kFriendAcceptReq = 3003,
    kFriendAcceptResp = 3004,
    kFriendListReq = 3005,
    kFriendListResp = 3006,
    kFriendStatusPush = 3007,
    kChatSendReq = 4001,
    kChatSendResp = 4002,
    kChatPush = 4003,
    kMailListReq = 5001,
    kMailListResp = 5002,
    kRankTopReq = 6001,
    kRankTopResp = 6002,
    kAnnouncementPush = 7001,
    kErrorResp = 9000,
};

struct MessageHeader {
    std::uint16_t magic = kMagic;
    std::uint8_t version = kVersion;
    CommandId cmd = CommandId::kErrorResp;
    std::uint32_t sequence = 0;
    std::uint32_t body_length = 0;
    std::uint32_t checksum = 0;
};

struct Message {
    MessageHeader header;
    std::string body;
};

enum class DecodeStatus {
    kOk,
    kIncomplete,
    kError,
};

struct DecodeResult {
    DecodeStatus status = DecodeStatus::kIncomplete;
    std::optional<Message> message;
    std::string error;
};

class MessageCodec {
public:
    [[nodiscard]] static std::string encode(CommandId cmd, std::uint32_t sequence, std::string body);
    [[nodiscard]] static DecodeResult decode_one(std::string& buffer);
};

[[nodiscard]] std::string command_name(CommandId cmd);
[[nodiscard]] Message make_message(CommandId cmd, std::uint32_t sequence, std::string body);

}  // namespace mmo::common::protocol
