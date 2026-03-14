#include "common/protocol/message.h"

#include <arpa/inet.h>

#include <array>
#include <cstring>

#include "common/crc/crc32.h"

namespace mmo::common::protocol {

namespace {

void append_u16(std::string& output, std::uint16_t value) {
    const std::uint16_t network_value = htons(value);
    output.append(reinterpret_cast<const char*>(&network_value), sizeof(network_value));
}

void append_u32(std::string& output, std::uint32_t value) {
    const std::uint32_t network_value = htonl(value);
    output.append(reinterpret_cast<const char*>(&network_value), sizeof(network_value));
}

std::uint16_t read_u16(const char* data) {
    std::uint16_t value = 0;
    std::memcpy(&value, data, sizeof(value));
    return ntohs(value);
}

std::uint32_t read_u32(const char* data) {
    std::uint32_t value = 0;
    std::memcpy(&value, data, sizeof(value));
    return ntohl(value);
}

}  // namespace

Message make_message(CommandId cmd, std::uint32_t sequence, std::string body) {
    Message message;
    message.header.magic = kMagic;
    message.header.version = kVersion;
    message.header.cmd = cmd;
    message.header.sequence = sequence;
    message.header.body_length = static_cast<std::uint32_t>(body.size());
    message.header.checksum = common::crc::crc32(body);
    message.body = std::move(body);
    return message;
}

std::string MessageCodec::encode(CommandId cmd, std::uint32_t sequence, std::string body) {
    const Message message = make_message(cmd, sequence, std::move(body));

    std::string encoded;
    encoded.reserve(kHeaderSize + message.body.size());
    append_u16(encoded, message.header.magic);
    encoded.push_back(static_cast<char>(message.header.version));
    append_u16(encoded, static_cast<std::uint16_t>(message.header.cmd));
    append_u32(encoded, message.header.sequence);
    append_u32(encoded, message.header.body_length);
    append_u32(encoded, message.header.checksum);
    encoded.append(message.body);
    return encoded;
}

DecodeResult MessageCodec::decode_one(std::string& buffer) {
    if (buffer.size() < kHeaderSize) {
        return {};
    }

    const char* data = buffer.data();
    const std::uint16_t magic = read_u16(data);
    if (magic != kMagic) {
        return {DecodeStatus::kError, std::nullopt, "invalid magic"};
    }

    const std::uint8_t version = static_cast<std::uint8_t>(buffer[2]);
    if (version != kVersion) {
        return {DecodeStatus::kError, std::nullopt, "unsupported version"};
    }

    const auto cmd = static_cast<CommandId>(read_u16(data + 3));
    const std::uint32_t sequence = read_u32(data + 5);
    const std::uint32_t body_length = read_u32(data + 9);
    const std::uint32_t checksum = read_u32(data + 13);

    if (body_length > kMaxBodyLen) {
        return {DecodeStatus::kError, std::nullopt, "body too large"};
    }

    if (buffer.size() < kHeaderSize + body_length) {
        return {};
    }

    std::string body = buffer.substr(kHeaderSize, body_length);
    buffer.erase(0, kHeaderSize + body_length);

    if (common::crc::crc32(body) != checksum) {
        return {DecodeStatus::kError, std::nullopt, "checksum mismatch"};
    }

    Message message;
    message.header.magic = magic;
    message.header.version = version;
    message.header.cmd = cmd;
    message.header.sequence = sequence;
    message.header.body_length = body_length;
    message.header.checksum = checksum;
    message.body = std::move(body);
    return {DecodeStatus::kOk, std::move(message), {}};
}

std::string command_name(CommandId cmd) {
    switch (cmd) {
        case CommandId::kLoginReq:
            return "LoginReq";
        case CommandId::kLoginResp:
            return "LoginResp";
        case CommandId::kHeartbeatReq:
            return "HeartbeatReq";
        case CommandId::kHeartbeatResp:
            return "HeartbeatResp";
        case CommandId::kMatchJoinReq:
            return "MatchJoinReq";
        case CommandId::kMatchJoinResp:
            return "MatchJoinResp";
        case CommandId::kMatchCancelReq:
            return "MatchCancelReq";
        case CommandId::kMatchCancelResp:
            return "MatchCancelResp";
        case CommandId::kMatchSuccessPush:
            return "MatchSuccessPush";
        case CommandId::kFriendApplyReq:
            return "FriendApplyReq";
        case CommandId::kFriendApplyResp:
            return "FriendApplyResp";
        case CommandId::kFriendAcceptReq:
            return "FriendAcceptReq";
        case CommandId::kFriendAcceptResp:
            return "FriendAcceptResp";
        case CommandId::kFriendListReq:
            return "FriendListReq";
        case CommandId::kFriendListResp:
            return "FriendListResp";
        case CommandId::kFriendStatusPush:
            return "FriendStatusPush";
        case CommandId::kChatSendReq:
            return "ChatSendReq";
        case CommandId::kChatSendResp:
            return "ChatSendResp";
        case CommandId::kChatPush:
            return "ChatPush";
        case CommandId::kMailListReq:
            return "MailListReq";
        case CommandId::kMailListResp:
            return "MailListResp";
        case CommandId::kRankTopReq:
            return "RankTopReq";
        case CommandId::kRankTopResp:
            return "RankTopResp";
        case CommandId::kAnnouncementPush:
            return "AnnouncementPush";
        case CommandId::kErrorResp:
            return "ErrorResp";
    }

    return "Unknown";
}

}  // namespace mmo::common::protocol
