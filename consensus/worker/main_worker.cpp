#include <iostream>
#include <string>
#include <csignal>

#include "worker_node.hpp"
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

    std::string worker_id = "worker-1";
    int port = 9001;
    std::string coord_host = "127.0.0.1";
    int coord_port = 8001;
    int num_threads = 4;

    if (argc >= 2) worker_id = argv[1];
    if (argc >= 3) port = std::stoi(argv[2]);
    if (argc >= 4) coord_port = std::stoi(argv[3]);
    if (argc >= 5) num_threads = std::stoi(argv[4]);

    LOG_INFO("MainWorker", "Initializing Worker Node [" + worker_id + "] on Port " + std::to_string(port) + " (Target Coordinator: Port " + std::to_string(coord_port) + ")");

    scheduler::WorkerNode worker(worker_id, "127.0.0.1", port, coord_host, coord_port, num_threads);
    worker.start();

    while (!g_stop_requested) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    LOG_INFO("MainWorker", "Stopping Worker Node [" + worker_id + "]...");
    worker.stop();
    return 0;
}
