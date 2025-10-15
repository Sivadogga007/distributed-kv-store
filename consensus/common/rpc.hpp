#ifndef SCHEDULER_RPC_HPP
#define SCHEDULER_RPC_HPP

#include <string>
#include <functional>
#include <thread>
#include <mutex>
#include <atomic>
#include <unordered_map>
#include <sstream>
#include <iostream>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>

#include "logger.hpp"

namespace scheduler {

struct RPCMessage {
    std::string method;
    std::string body;
};

class RPCServer {
public:
    explicit RPCServer(int port) : port_(port), server_fd_(-1), running_(false) {}

    ~RPCServer() {
        stop();
    }

    void register_handler(const std::string& method, std::function<std::string(const std::string&)> handler) {
        std::lock_guard<std::mutex> lock(handlers_mutex_);
        handlers_[method] = handler;
    }

    bool start() {
        server_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (server_fd_ < 0) {
            LOG_ERROR("RPCServer", "Failed to create socket");
            return false;
        }

        int opt = 1;
        setsockopt(server_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = INADDR_ANY;
        address.sin_port = htons(port_);

        if (bind(server_fd_, (struct sockaddr*)&address, sizeof(address)) < 0) {
            LOG_ERROR("RPCServer", "Failed to bind to port " + std::to_string(port_));
            close(server_fd_);
            return false;
        }

        if (listen(server_fd_, 128) < 0) {
            LOG_ERROR("RPCServer", "Failed to listen on socket");
            close(server_fd_);
            return false;
        }

        running_ = true;
        accept_thread_ = std::thread(&RPCServer::accept_loop, this);
        LOG_INFO("RPCServer", "RPC Server listening on port " + std::to_string(port_));
        return true;
    }

    void stop() {
        if (!running_) return;
        running_ = false;
        if (server_fd_ >= 0) {
            close(server_fd_);
            server_fd_ = -1;
        }
        if (accept_thread_.joinable()) {
            accept_thread_.join();
        }
        LOG_INFO("RPCServer", "RPC Server stopped");
    }

private:
    void accept_loop() {
        while (running_) {
            sockaddr_in client_addr{};
            socklen_t addr_len = sizeof(client_addr);
            int client_fd = accept(server_fd_, (struct sockaddr*)&client_addr, &addr_len);
            if (client_fd < 0) {
                if (!running_) break;
                continue;
            }

            // Handle connection in worker thread
            std::thread([this, client_fd]() {
                handle_client(client_fd);
            }).detach();
        }
    }

    void handle_client(int client_fd) {
        char buffer[4096];
        std::string raw_request;
        ssize_t bytes_read = 0;

        while ((bytes_read = read(client_fd, buffer, sizeof(buffer) - 1)) > 0) {
            buffer[bytes_read] = '\0';
            raw_request.append(buffer, bytes_read);

            size_t pos = raw_request.find("\n--END--\n");
            if (pos != std::string::npos) {
                std::string msg = raw_request.substr(0, pos);
                std::string response = process_message(msg);
                response += "\n--END--\n";
                write(client_fd, response.c_str(), response.size());
                break;
            }
        }
        close(client_fd);
    }

    std::string process_message(const std::string& raw) {
        size_t space_pos = raw.find(' ');
        if (space_pos == std::string::npos) {
            return "ERROR|Invalid format";
        }

        std::string method = raw.substr(0, space_pos);
        std::string body = raw.substr(space_pos + 1);

        std::function<std::string(const std::string&)> handler;
        {
            std::lock_guard<std::mutex> lock(handlers_mutex_);
            auto it = handlers_.find(method);
            if (it != handlers_.end()) {
                handler = it->second;
            }
        }

        if (handler) {
            try {
                return handler(body);
            } catch (const std::exception& e) {
                return "ERROR|" + std::string(e.what());
            }
        } else {
            return "ERROR|Method not found: " + method;
        }
    }

    int port_;
    int server_fd_;
    std::atomic<bool> running_;
    std::thread accept_thread_;

    std::mutex handlers_mutex_;
    std::unordered_map<std::string, std::function<std::string(const std::string&)>> handlers_;
};

class RPCClient {
public:
    static std::string send_request(const std::string& host, int port, const std::string& method, const std::string& body, int timeout_ms = 3000) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) {
            return "ERROR|Failed to create socket";
        }

        struct timeval tv;
        tv.tv_sec = timeout_ms / 1000;
        tv.tv_usec = (timeout_ms % 1000) * 1000;
        setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, (const char*)&tv, sizeof(tv));
        setsockopt(sock, SOL_SOCKET, SO_SNDTIMEO, (const char*)&tv, sizeof(tv));

        sockaddr_in serv_addr{};
        serv_addr.sin_family = AF_INET;
        serv_addr.sin_port = htons(port);
        inet_pton(AF_INET, host.c_str(), &serv_addr.sin_addr);

        if (connect(sock, (struct sockaddr*)&serv_addr, sizeof(serv_addr)) < 0) {
            close(sock);
            return "ERROR|Connection failed to " + host + ":" + std::to_string(port);
        }

        std::string payload = method + " " + body + "\n--END--\n";
        write(sock, payload.c_str(), payload.size());

        char buffer[4096];
        std::string response;
        ssize_t bytes_read = 0;

        while ((bytes_read = read(sock, buffer, sizeof(buffer) - 1)) > 0) {
            buffer[bytes_read] = '\0';
            response.append(buffer, bytes_read);

            size_t pos = response.find("\n--END--\n");
            if (pos != std::string::npos) {
                response = response.substr(0, pos);
                break;
            }
        }

        close(sock);
        return response.empty() ? "ERROR|Empty response" : response;
    }
};

} // namespace scheduler

#endif // SCHEDULER_RPC_HPP
