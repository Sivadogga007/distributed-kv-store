#include <iostream>
#include <vector>
#include <thread>
#include <chrono>
#include <iomanip>
#include <cassert>
#include <atomic>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

#include "../net/core/async_server.hpp"
#include "../net/core/thread_per_connection_server.hpp"
#include "../net/http/http_router.hpp"
#include "../net/common/metrics.hpp"

using namespace async_server;

void run_client_load_simulation(int port, int num_clients, int requests_per_client) {
    std::vector<std::thread> clients;
    std::atomic<int> completed_requests{0};

    for (int i = 0; i < num_clients; ++i) {
        clients.emplace_back([port, requests_per_client, &completed_requests]() {
            int sock = socket(AF_INET, SOCK_STREAM, 0);
            if (sock < 0) return;

            struct timeval tv;
            tv.tv_sec = 2;
            tv.tv_usec = 0;
            setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof(tv));
            setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char*)&tv, sizeof(tv));

            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = htons(port);
            inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

            if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
                close(sock);
                return;
            }

            std::string req = "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n";
            char buf[1024];

            for (int r = 0; r < requests_per_client; ++r) {
                if (write(sock, req.data(), req.size()) <= 0) break;
                ssize_t n = read(sock, buf, sizeof(buf));
                if (n > 0) {
                    completed_requests++;
                } else {
                    break;
                }
            }
            close(sock);
        });
    }

    for (auto& c : clients) c.join();
}

void run_4way_benchmark() {
    std::cout << "\n==========================================================================================" << std::endl;
    std::cout << "  4-WAY ARCHITECTURE BENCHMARK: Thread-Per-Conn vs Poll vs Epoll vs io_uring " << std::endl;
    std::cout << "==========================================================================================" << std::endl;
    std::cout << std::left << std::setw(28) << "Server Architecture"
              << std::setw(12) << "Clients"
              << std::setw(16) << "Total Reqs"
              << std::setw(14) << "Time (s)"
              << std::setw(18) << "Throughput (QPS)" << std::endl;
    std::cout << "------------------------------------------------------------------------------------------" << std::endl;

    HttpRouter router;
    router.get("/health", [](const HttpRequest&) -> HttpResponse {
        HttpResponse resp;
        resp.status = HttpStatus::OK;
        resp.body = "OK";
        return resp;
    });

    const std::vector<int> client_concurrencies = {10, 50, 100, 200};

    // 1. Thread-Per-Connection Baseline
    for (int num_clients : client_concurrencies) {
        int port = 11000 + num_clients;
        ThreadPerConnectionServer server(port, router);
        if (!server.start()) continue;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        int reqs_per_client = 100;
        int total_reqs = num_clients * reqs_per_client;

        auto start = std::chrono::high_resolution_clock::now();
        run_client_load_simulation(port, num_clients, reqs_per_client);
        auto end = std::chrono::high_resolution_clock::now();

        double duration = std::chrono::duration<double>(end - start).count();
        double qps = total_reqs / (duration > 0 ? duration : 0.001);

        server.stop();

        std::cout << std::left << std::setw(28) << "Thread-Per-Conn (Base)"
                  << std::setw(12) << num_clients
                  << std::setw(16) << total_reqs
                  << std::setw(14) << std::fixed << std::setprecision(3) << duration
                  << std::setw(18) << std::fixed << std::setprecision(0) << qps << std::endl;
    }

    std::cout << "------------------------------------------------------------------------------------------" << std::endl;

    // 2. POSIX poll() O(N) Reactor
    for (int num_clients : client_concurrencies) {
        int port = 21000 + num_clients;
        AsyncServer server(port, router, 4, 10000, EventLoopType::PollReactor);
        if (!server.start()) continue;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        int reqs_per_client = 100;
        int total_reqs = num_clients * reqs_per_client;

        auto start = std::chrono::high_resolution_clock::now();
        run_client_load_simulation(port, num_clients, reqs_per_client);
        auto end = std::chrono::high_resolution_clock::now();

        double duration = std::chrono::duration<double>(end - start).count();
        double qps = total_reqs / (duration > 0 ? duration : 0.001);

        server.stop();

        std::cout << std::left << std::setw(28) << "POSIX poll() O(N) Reactor"
                  << std::setw(12) << num_clients
                  << std::setw(16) << total_reqs
                  << std::setw(14) << std::fixed << std::setprecision(3) << duration
                  << std::setw(18) << std::fixed << std::setprecision(0) << qps << std::endl;
    }

    std::cout << "------------------------------------------------------------------------------------------" << std::endl;

    // 3. Linux epoll() Edge-Triggered Readiness Reactor
    for (int num_clients : client_concurrencies) {
        int port = 31000 + num_clients;
        AsyncServer server(port, router, 4, 10000, EventLoopType::EpollReactor);
        if (!server.start()) continue;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        int reqs_per_client = 100;
        int total_reqs = num_clients * reqs_per_client;

        auto start = std::chrono::high_resolution_clock::now();
        run_client_load_simulation(port, num_clients, reqs_per_client);
        auto end = std::chrono::high_resolution_clock::now();

        double duration = std::chrono::duration<double>(end - start).count();
        double qps = total_reqs / (duration > 0 ? duration : 0.001);

        server.stop();

        std::cout << std::left << std::setw(28) << "Linux epoll() Reactor"
                  << std::setw(12) << num_clients
                  << std::setw(16) << total_reqs
                  << std::setw(14) << std::fixed << std::setprecision(3) << duration
                  << std::setw(18) << std::fixed << std::setprecision(0) << qps << std::endl;
    }

    std::cout << "------------------------------------------------------------------------------------------" << std::endl;

    // 4. Linux io_uring Completion Ring Reactor
    for (int num_clients : client_concurrencies) {
        int port = 41000 + num_clients;
        AsyncServer server(port, router, 4, 10000, EventLoopType::IOUringCompletion);
        if (!server.start()) continue;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));

        int reqs_per_client = 100;
        int total_reqs = num_clients * reqs_per_client;

        auto start = std::chrono::high_resolution_clock::now();
        run_client_load_simulation(port, num_clients, reqs_per_client);
        auto end = std::chrono::high_resolution_clock::now();

        double duration = std::chrono::duration<double>(end - start).count();
        double qps = total_reqs / (duration > 0 ? duration : 0.001);

        server.stop();

        std::cout << std::left << std::setw(28) << "Linux io_uring Ring Reactor"
                  << std::setw(12) << num_clients
                  << std::setw(16) << total_reqs
                  << std::setw(14) << std::fixed << std::setprecision(3) << duration
                  << std::setw(18) << std::fixed << std::setprecision(0) << qps << std::endl;
    }
}

int main() {
    std::cout << "==========================================================================================" << std::endl;
    std::cout << "       CONCURRENT ASYNC REQUEST SERVER BENCHMARK SUITE (4-WAY COMPARISON)       " << std::endl;
    std::cout << "==========================================================================================" << std::endl;

    run_4way_benchmark();

    std::cout << "\nBenchmark execution completed successfully!" << std::endl;
    return 0;
}
