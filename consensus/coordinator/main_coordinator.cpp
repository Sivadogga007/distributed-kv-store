#include <iostream>
#include <string>
#include <vector>
#include <unordered_map>
#include <csignal>

#include "coordinator_server.hpp"
#include "../common/logger.hpp"

static std::atomic<bool> g_stop_requested{false};

void signal_handler(int signal) {
    if (signal == SIGINT || signal == SIGTERM) {
        g_stop_requested = true;
    }
}

int main(int argc, char* argv[]) {
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    std::string coordinator_id = "coordinator-1";
    int rpc_port = 8001;

    if (argc >= 2) coordinator_id = argv[1];
    if (argc >= 3) rpc_port = std::stoi(argv[2]);

    std::vector<std::string> peer_ids;
    std::unordered_map<std::string, int> peer_ports;

    // Parse peers e.g., peer1:8002 peer2:8003
    for (int i = 3; i < argc; ++i) {
        std::string peer_spec = argv[i];
        size_t colon_pos = peer_spec.find(':');
        if (colon_pos != std::string::npos) {
            std::string peer_id = peer_spec.substr(0, colon_pos);
            int peer_port = std::stoi(peer_spec.substr(colon_pos + 1));
            peer_ids.push_back(peer_id);
            peer_ports[peer_id] = peer_port;
        }
    }

    LOG_INFO("MainCoordinator", "Initializing Coordinator Node [" + coordinator_id + "] on Port " + std::to_string(rpc_port));

    scheduler::CoordinatorServer coordinator(coordinator_id, rpc_port, peer_ids, peer_ports);
    coordinator.start();

    while (!g_stop_requested) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    LOG_INFO("MainCoordinator", "Stopping Coordinator Node [" + coordinator_id + "]...");
    coordinator.stop();
    return 0;
}
