#include "gateway/token_auth.h"

#include <chrono>
#include <functional>
#include <sstream>
#include <string_view>
#include <vector>

namespace mmo::gateway {

namespace {

std::vector<std::string> split(std::string_view input, char separator) {
    std::vector<std::string> parts;
    std::string current;
    for (char ch : input) {
        if (ch == separator) {
            parts.push_back(current);
            current.clear();
            continue;
        }
        current.push_back(ch);
    }
    parts.push_back(current);
    return parts;
}

std::uint64_t now_epoch_seconds() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

}  // namespace

TokenAuthenticator::TokenAuthenticator(std::string secret) : secret_(std::move(secret)) {}

std::string TokenAuthenticator::issue(std::uint64_t uid, std::chrono::hours ttl) const {
    const auto expire_at = now_epoch_seconds() + static_cast<std::uint64_t>(ttl.count() * 3600);
    std::ostringstream stream;
    stream << uid << ':' << expire_at << ':' << signature_for(uid, expire_at);
    return stream.str();
}

bool TokenAuthenticator::validate(std::uint64_t uid, std::string_view token) const {
    const auto parts = split(token, ':');
    if (parts.size() != 3) {
        return false;
    }

    try {
        const auto parsed_uid = static_cast<std::uint64_t>(std::stoull(parts[0]));
        const auto expire_at = static_cast<std::uint64_t>(std::stoull(parts[1]));
        if (parsed_uid != uid) {
            return false;
        }
        if (expire_at < now_epoch_seconds()) {
            return false;
        }
        return signature_for(uid, expire_at) == parts[2];
    } catch (...) {
        return false;
    }
}

std::string TokenAuthenticator::signature_for(std::uint64_t uid, std::uint64_t expire_at) const {
    const std::string payload = secret_ + ':' + std::to_string(uid) + ':' + std::to_string(expire_at);
    return std::to_string(std::hash<std::string>{}(payload));
}

}  // namespace mmo::gateway
