#include <atomic>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>

#include "app/mmo_server_app.h"

namespace {

std::atomic<bool> g_running{true};

void handle_signal(int) {
    g_running = false;
}

}  // namespace

int main(int argc, char** argv) {
    std::string config_path = "lua/match_config.lua";
    std::uint16_t port = 7777;
    std::uint64_t issue_token_uid = 0;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--config" && i + 1 < argc) {
            config_path = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            port = static_cast<std::uint16_t>(std::stoi(argv[++i]));
        } else if (arg == "--issue-token" && i + 1 < argc) {
            issue_token_uid = static_cast<std::uint64_t>(std::stoull(argv[++i]));
        }
    }

    mmo::app::MmoServerApp app(config_path, port);
    if (issue_token_uid != 0) {
        std::cout << app.issue_token(issue_token_uid) << '\n';
        return 0;
    }

    if (!app.start()) {
        std::cerr << "failed to start MMO server\n";
        return 1;
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    while (g_running.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    app.stop();
    return 0;
}
