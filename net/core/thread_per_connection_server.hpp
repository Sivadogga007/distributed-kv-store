#ifndef ASYNC_SERVER_THREAD_PER_CONNECTION_SERVER_HPP
#define ASYNC_SERVER_THREAD_PER_CONNECTION_SERVER_HPP

#include <string>
#include <thread>
#include <vector>
#include <atomic>
#include <mutex>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#include "../http/http_parser.hpp"
#include "../http/http_router.hpp"
#include "../common/logger.hpp"
#include "../common/metrics.hpp"

namespace async_server {

class ThreadPerConnectionServer {
public:
    explicit ThreadPerConnectionServer(int port, HttpRouter router)
        : port_(port), router_(router), listen_fd_(-1), running_(false) {}

    ~ThreadPerConnectionServer() {
        stop();
    }

    bool start() {
        listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) return false;

        int opt = 1;
        setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port = htons(port_);

        if (bind(listen_fd_, (struct sockaddr*)&addr, sizeof(addr)) < 0) return false;
        if (listen(listen_fd_, 512) < 0) return false;

        running_ = true;
        accept_thread_ = std::thread(&ThreadPerConnectionServer::accept_loop, this);
        LOG_INFO("ThreadPerConnectionServer", "Baseline thread-per-connection server listening on port " + std::to_string(port_));
        return true;
    }

    void stop() {
        if (!running_) return;
        running_ = false;
        if (listen_fd_ >= 0) {
            shutdown(listen_fd_, SHUT_RDWR);
            close(listen_fd_);
            listen_fd_ = -1;
        }
        if (accept_thread_.joinable()) {
            accept_thread_.join();
        }

        std::lock_guard<std::mutex> lock(threads_mutex_);
        for (auto& t : worker_threads_) {
            if (t.joinable()) t.join();
        }
        worker_threads_.clear();
        LOG_INFO("ThreadPerConnectionServer", "Baseline server stopped");
    }

private:
    void accept_loop() {
        while (running_) {
            sockaddr_in client_addr{};
            socklen_t addr_len = sizeof(client_addr);
            int client_fd = accept(listen_fd_, (struct sockaddr*)&client_addr, &addr_len);
            if (client_fd < 0) {
                if (!running_) break;
                continue;
            }

            ServerMetrics::getInstance().record_connection_accepted();

            std::lock_guard<std::mutex> lock(threads_mutex_);
            worker_threads_.emplace_back([this, client_fd]() {
                handle_client_blocking(client_fd);
            });
        }
    }

    void handle_client_blocking(int client_fd) {
        char buffer[4096];
        HttpParser parser;
        bool keep_alive = true;

        while (running_ && keep_alive) {
            ssize_t bytes_read = read(client_fd, buffer, sizeof(buffer));
            if (bytes_read <= 0) break;

            auto start = std::chrono::steady_clock::now();
            auto state = parser.parse(buffer, bytes_read);

            if (state == ParseState::Complete) {
                const auto& req = parser.get_request();
                keep_alive = req.keep_alive;

                HttpResponse resp = router_.dispatch(req);
                resp.keep_alive = keep_alive;

                std::string serialized = resp.serialize();
                write(client_fd, serialized.data(), serialized.size());

                auto end = std::chrono::steady_clock::now();
                int64_t latency_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
                ServerMetrics::getInstance().record_request_processed(latency_us);

                parser.reset();
            } else if (state == ParseState::Error) {
                break;
            }
        }

        close(client_fd);
        ServerMetrics::getInstance().record_connection_closed();
    }

    int port_;
    HttpRouter router_;
    int listen_fd_;
    std::atomic<bool> running_;
    std::thread accept_thread_;

    std::mutex threads_mutex_;
    std::vector<std::thread> worker_threads_;
};

} // namespace async_server

#endif // ASYNC_SERVER_THREAD_PER_CONNECTION_SERVER_HPP
