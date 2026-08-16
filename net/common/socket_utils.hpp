#ifndef ASYNC_SERVER_SOCKET_UTILS_HPP
#define ASYNC_SERVER_SOCKET_UTILS_HPP

#include <fcntl.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <string>
#include <iostream>

#include "logger.hpp"

namespace async_server {

class SocketUtils {
public:
    static bool set_nonblocking(int fd) {
        int flags = fcntl(fd, F_GETFL, 0);
        if (flags == -1) return false;
        return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
    }

    static bool set_tcp_nodelay(int fd) {
        int opt = 1;
        return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt)) == 0;
    }

    static bool set_reuseaddr(int fd) {
        int opt = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
        setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif
        return true;
    }

    static int create_listen_socket(int port, bool non_blocking = true) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            LOG_ERROR("SocketUtils", "Failed to create socket");
            return -1;
        }

        if (!set_reuseaddr(fd)) {
            LOG_WARN("SocketUtils", "Failed to set SO_REUSEADDR");
        }

        if (non_blocking && !set_nonblocking(fd)) {
            LOG_ERROR("SocketUtils", "Failed to set O_NONBLOCK on listen socket");
            close(fd);
            return -1;
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port = htons(port);

        if (bind(fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
            LOG_ERROR("SocketUtils", "Failed to bind to port " + std::to_string(port));
            close(fd);
            return -1;
        }

        if (listen(fd, 1024) < 0) {
            LOG_ERROR("SocketUtils", "Failed to listen on socket");
            close(fd);
            return -1;
        }

        return fd;
    }
};

} // namespace async_server

#endif // ASYNC_SERVER_SOCKET_UTILS_HPP
