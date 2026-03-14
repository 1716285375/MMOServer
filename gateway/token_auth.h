#pragma once

#include <chrono>
#include <cstdint>
#include <string>

namespace mmo::gateway {

class TokenAuthenticator {
public:
    explicit TokenAuthenticator(std::string secret);

    [[nodiscard]] std::string issue(std::uint64_t uid, std::chrono::hours ttl = std::chrono::hours(24)) const;
    [[nodiscard]] bool validate(std::uint64_t uid, std::string_view token) const;

private:
    [[nodiscard]] std::string signature_for(std::uint64_t uid, std::uint64_t expire_at) const;

    std::string secret_;
};

}  // namespace mmo::gateway
