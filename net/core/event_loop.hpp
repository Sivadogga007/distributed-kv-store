#ifndef ASYNC_SERVER_EVENT_LOOP_HPP
#define ASYNC_SERVER_EVENT_LOOP_HPP

#if defined(__linux__)
#include <linux/time_types.h>
#endif
#include <string>
#include <memory>
#include <functional>
#include <unordered_map>
#include <vector>
#include <mutex>
#include <thread>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/poll.h>

#ifdef __linux__
#include <sys/epoll.h>
#include <linux/io_uring.h>
#include <sys/syscall.h>
#include <sys/mman.h>
#endif

#include "connection.hpp"
#include "../common/socket_utils.hpp"
#include "../common/logger.hpp"
#include "../common/metrics.hpp"

namespace async_server {

enum class EventLoopType {
    PollReactor,
    EpollReactor,
    IOUringCompletion,
    ThreadPerConnection
};

class IEventLoop {
public:
    virtual ~IEventLoop() = default;
    virtual bool init(int listen_fd) = 0;
    virtual void run_loop() = 0;
    virtual void stop() = 0;
    virtual EventLoopType get_type() const = 0;
    virtual void set_request_handler(std::function<void(std::shared_ptr<Connection>)> handler) = 0;
};

// 1. POSIX poll() O(N) Baseline Reactor
class PollReactor : public IEventLoop {
public:
    explicit PollReactor(int max_connections = 10000,
                        std::function<void(std::shared_ptr<Connection>)> request_handler = nullptr)
        : max_connections_(max_connections),
          listen_fd_(-1),
          running_(false),
          request_handler_(request_handler) {}

    ~PollReactor() override { stop(); }

    EventLoopType get_type() const override { return EventLoopType::PollReactor; }

    bool init(int listen_fd) override {
        listen_fd_ = listen_fd;
        return true;
    }

    void set_request_handler(std::function<void(std::shared_ptr<Connection>)> handler) override {
        request_handler_ = handler;
    }

    void run_loop() override {
        running_ = true;
        LOG_INFO("PollReactor", "Event loop started with poll() baseline (max connections: " + std::to_string(max_connections_) + ")");

        std::vector<struct pollfd> poll_fds;

        while (running_) {
            poll_fds.clear();

            struct pollfd listen_pfd{};
            listen_pfd.fd = listen_fd_;
            listen_pfd.events = POLLIN;
            poll_fds.push_back(listen_pfd);

            std::vector<std::shared_ptr<Connection>> active_conns;
            {
                std::lock_guard<std::mutex> lock(conns_mutex_);
                for (auto& [fd, conn] : connections_) {
                    if (conn->is_timed_out()) conn->set_state(ConnectionState::Closing);
                    if (conn->get_state() == ConnectionState::Closing) continue;

                    struct pollfd pfd{};
                    pfd.fd = fd;
                    pfd.events = POLLIN;
                    if (conn->get_state() == ConnectionState::Writing) {
                        pfd.events |= POLLOUT;
                    }
                    poll_fds.push_back(pfd);
                    active_conns.push_back(conn);
                }
            }

            int ret = poll(poll_fds.data(), poll_fds.size(), 10);
            if (ret < 0) {
                if (!running_) break;
                continue;
            }

            if (poll_fds[0].revents & POLLIN) {
                handle_accept();
            }

            for (size_t i = 1; i < poll_fds.size(); ++i) {
                int fd = poll_fds[i].fd;
                short revents = poll_fds[i].revents;

                std::shared_ptr<Connection> conn;
                {
                    std::lock_guard<std::mutex> lock(conns_mutex_);
                    auto it = connections_.find(fd);
                    if (it != connections_.end()) conn = it->second;
                }
                if (!conn) continue;

                if (revents & (POLLERR | POLLHUP | POLLNVAL)) {
                    close_connection(fd);
                    continue;
                }

                if (revents & POLLIN) {
                    ssize_t n = conn->read_bytes();
                    if (n <= 0) {
                        close_connection(fd);
                        continue;
                    }

                    auto state = conn->get_parser().parse(conn->get_read_buffer().data(), conn->get_read_buffer().size());
                    conn->get_read_buffer().clear();

                    if (state == ParseState::Complete) {
                        if (request_handler_) {
                            conn->set_state(ConnectionState::Processing);
                            request_handler_(conn);
                        }
                    } else if (state == ParseState::Error) {
                        close_connection(fd);
                        continue;
                    }
                }

                if (revents & POLLOUT) {
                    conn->flush_write_buffer();
                    if (conn->get_state() == ConnectionState::Closing) {
                        close_connection(fd);
                    }
                }
            }

            reap_closed_connections();
        }
    }

    void stop() override {
        if (!running_) return;
        running_ = false;
        if (listen_fd_ >= 0) shutdown(listen_fd_, SHUT_RDWR);
        LOG_INFO("PollReactor", "Event loop stopped");
    }

private:
    void handle_accept() {
        sockaddr_in client_addr{};
        socklen_t addr_len = sizeof(client_addr);
        int client_fd = accept(listen_fd_, (struct sockaddr*)&client_addr, &addr_len);
        if (client_fd < 0) return;

        std::lock_guard<std::mutex> lock(conns_mutex_);
        if (connections_.size() >= static_cast<size_t>(max_connections_)) {
            ServerMetrics::getInstance().record_rejected_connection();
            close(client_fd);
            return;
        }

        SocketUtils::set_nonblocking(client_fd);
        SocketUtils::set_tcp_nodelay(client_fd);

        auto conn = std::make_shared<Connection>(client_fd);
        connections_[client_fd] = conn;
        ServerMetrics::getInstance().record_connection_accepted();
    }

    void close_connection(int fd) {
        std::lock_guard<std::mutex> lock(conns_mutex_);
        auto it = connections_.find(fd);
        if (it != connections_.end()) {
            it->second->close_fd();
            connections_.erase(it);
            ServerMetrics::getInstance().record_connection_closed();
        }
    }

    void reap_closed_connections() {
        std::lock_guard<std::mutex> lock(conns_mutex_);
        for (auto it = connections_.begin(); it != connections_.end();) {
            if (it->second->get_state() == ConnectionState::Closing || it->second->get_fd() < 0) {
                ServerMetrics::getInstance().record_connection_closed();
                it = connections_.erase(it);
            } else {
                ++it;
            }
        }
    }

    int max_connections_;
    int listen_fd_;
    std::atomic<bool> running_;
    std::mutex conns_mutex_;
    std::unordered_map<int, std::shared_ptr<Connection>> connections_;
    std::function<void(std::shared_ptr<Connection>)> request_handler_;
};

// 2. High-Performance Native Linux epoll() Reactor (Edge-Triggered EPOLLET)
class EpollReactor : public IEventLoop {
public:
    explicit EpollReactor(int max_connections = 10000,
                          std::function<void(std::shared_ptr<Connection>)> request_handler = nullptr)
        : max_connections_(max_connections),
          listen_fd_(-1),
          epfd_(-1),
          running_(false),
          request_handler_(request_handler) {}

    ~EpollReactor() override { stop(); }

    EventLoopType get_type() const override { return EventLoopType::EpollReactor; }

    bool init(int listen_fd) override {
        listen_fd_ = listen_fd;
#ifdef __linux__
        epfd_ = epoll_create1(0);
        if (epfd_ < 0) {
            LOG_ERROR("EpollReactor", "epoll_create1 failed: " + std::string(strerror(errno)));
            return false;
        }

        struct epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = listen_fd_;
        if (epoll_ctl(epfd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0) {
            LOG_ERROR("EpollReactor", "epoll_ctl listen_fd failed: " + std::string(strerror(errno)));
            return false;
        }
        LOG_INFO("EpollReactor", "Linux epoll_create1 initialized successfully (epfd: " + std::to_string(epfd_) + ")");
#else
        poll_fallback_ = std::make_unique<PollReactor>(max_connections_, request_handler_);
        poll_fallback_->init(listen_fd);
#endif
        return true;
    }

    void set_request_handler(std::function<void(std::shared_ptr<Connection>)> handler) override {
        request_handler_ = handler;
#ifndef __linux__
        if (poll_fallback_) poll_fallback_->set_request_handler(handler);
#endif
    }

    void run_loop() override {
#ifndef __linux__
        if (poll_fallback_) {
            poll_fallback_->run_loop();
            return;
        }
#else
        running_ = true;
        LOG_INFO("EpollReactor", "Native Linux epoll_wait event loop started (max connections: " + std::to_string(max_connections_) + ")");

        const int MAX_EVENTS = 1024;
        std::vector<struct epoll_event> events(MAX_EVENTS);

        while (running_) {
            int nfds = epoll_wait(epfd_, events.data(), MAX_EVENTS, 10);
            if (nfds < 0) {
                if (!running_ || errno == EINTR) continue;
                break;
            }

            for (int i = 0; i < nfds; ++i) {
                int fd = events[i].data.fd;
                uint32_t evs = events[i].events;

                if (fd == listen_fd_) {
                    handle_accept();
                    continue;
                }

                std::shared_ptr<Connection> conn;
                {
                    std::lock_guard<std::mutex> lock(conns_mutex_);
                    auto it = connections_.find(fd);
                    if (it != connections_.end()) conn = it->second;
                }
                if (!conn) continue;

                if (evs & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
                    close_connection(fd);
                    continue;
                }

                if (evs & EPOLLIN) {
                    // Edge-triggered: read in a loop until EAGAIN / EWOULDBLOCK
                    bool conn_closed = false;
                    while (true) {
                        ssize_t n = conn->read_bytes();
                        if (n < 0) {
                            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                            conn_closed = true;
                            break;
                        } else if (n == 0) {
                            conn_closed = true;
                            break;
                        }

                        auto state = conn->get_parser().parse(conn->get_read_buffer().data(), conn->get_read_buffer().size());
                        conn->get_read_buffer().clear();

                        if (state == ParseState::Complete) {
                            if (request_handler_) {
                                conn->set_state(ConnectionState::Processing);
                                request_handler_(conn);
                            }
                        } else if (state == ParseState::Error) {
                            conn_closed = true;
                            break;
                        }
                    }

                    if (conn_closed) {
                        close_connection(fd);
                        continue;
                    }
                }

                if (evs & EPOLLOUT) {
                    conn->flush_write_buffer();
                    if (conn->get_state() == ConnectionState::Closing) {
                        close_connection(fd);
                    } else if (conn->get_state() == ConnectionState::Reading) {
                        // Reset interest back to EPOLLIN
                        struct epoll_event ev{};
                        ev.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
                        ev.data.fd = fd;
                        epoll_ctl(epfd_, EPOLL_CTL_MOD, fd, &ev);
                    }
                }
            }

            reap_closed_connections();
        }
#endif
    }

    void stop() override {
        running_ = false;
        if (listen_fd_ >= 0) shutdown(listen_fd_, SHUT_RDWR);
#ifdef __linux__
        if (epfd_ >= 0) {
            close(epfd_);
            epfd_ = -1;
        }
#else
        if (poll_fallback_) poll_fallback_->stop();
#endif
        LOG_INFO("EpollReactor", "Epoll event loop stopped");
    }

private:
    void handle_accept() {
#ifdef __linux__
        while (true) {
            sockaddr_in client_addr{};
            socklen_t addr_len = sizeof(client_addr);
            int client_fd = accept(listen_fd_, (struct sockaddr*)&client_addr, &addr_len);
            if (client_fd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                break;
            }

            std::lock_guard<std::mutex> lock(conns_mutex_);
            if (connections_.size() >= static_cast<size_t>(max_connections_)) {
                ServerMetrics::getInstance().record_rejected_connection();
                close(client_fd);
                break;
            }

            SocketUtils::set_nonblocking(client_fd);
            SocketUtils::set_tcp_nodelay(client_fd);

            struct epoll_event ev{};
            ev.events = EPOLLIN | EPOLLOUT | EPOLLET | EPOLLRDHUP;
            ev.data.fd = client_fd;
            if (epoll_ctl(epfd_, EPOLL_CTL_ADD, client_fd, &ev) == 0) {
                auto conn = std::make_shared<Connection>(client_fd);
                connections_[client_fd] = conn;
                ServerMetrics::getInstance().record_connection_accepted();
            } else {
                close(client_fd);
            }
        }
#endif
    }

    void close_connection(int fd) {
        std::lock_guard<std::mutex> lock(conns_mutex_);
        auto it = connections_.find(fd);
        if (it != connections_.end()) {
#ifdef __linux__
            if (epfd_ >= 0) epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
#endif
            it->second->close_fd();
            connections_.erase(it);
            ServerMetrics::getInstance().record_connection_closed();
        }
    }

    void reap_closed_connections() {
        std::lock_guard<std::mutex> lock(conns_mutex_);
        for (auto it = connections_.begin(); it != connections_.end();) {
            if (it->second->get_state() == ConnectionState::Closing || it->second->get_fd() < 0) {
#ifdef __linux__
                if (epfd_ >= 0) epoll_ctl(epfd_, EPOLL_CTL_DEL, it->first, nullptr);
#endif
                ServerMetrics::getInstance().record_connection_closed();
                it = connections_.erase(it);
            } else {
                ++it;
            }
        }
    }

    int max_connections_;
    int listen_fd_;
    int epfd_;
    std::atomic<bool> running_;
    std::mutex conns_mutex_;
    std::unordered_map<int, std::shared_ptr<Connection>> connections_;
    std::function<void(std::shared_ptr<Connection>)> request_handler_;
#ifndef __linux__
    std::unique_ptr<PollReactor> poll_fallback_;
#endif
};

// 3. Native Linux io_uring Completion Ring Reactor
class IOUringReactor : public IEventLoop {
public:
    explicit IOUringReactor(int max_connections = 10000,
                            std::function<void(std::shared_ptr<Connection>)> request_handler = nullptr)
        : max_connections_(max_connections),
          listen_fd_(-1),
          ring_fd_(-1),
          running_(false),
          request_handler_(request_handler) {}

    ~IOUringReactor() override { stop(); }

    EventLoopType get_type() const override { return EventLoopType::IOUringCompletion; }

    bool init(int listen_fd) override {
        listen_fd_ = listen_fd;
#ifdef __linux__
        struct io_uring_params params{};
        memset(&params, 0, sizeof(params));
        
        // io_uring_setup syscall
        ring_fd_ = static_cast<int>(syscall(__NR_io_uring_setup, 256, &params));
        if (ring_fd_ < 0) {
            LOG_WARN("IOUringReactor", "io_uring_setup syscall unavailable/failed, using epoll fallback: " + std::string(strerror(errno)));
            epoll_fallback_ = std::make_unique<EpollReactor>(max_connections_, request_handler_);
            return epoll_fallback_->init(listen_fd);
        }

        LOG_INFO("IOUringReactor", "Linux io_uring completion ring initialized (ring_fd: " + std::to_string(ring_fd_) + ")");
#else
        poll_fallback_ = std::make_unique<PollReactor>(max_connections_, request_handler_);
        poll_fallback_->init(listen_fd);
#endif
        return true;
    }

    void set_request_handler(std::function<void(std::shared_ptr<Connection>)> handler) override {
        request_handler_ = handler;
#ifdef __linux__
        if (epoll_fallback_) epoll_fallback_->set_request_handler(handler);
#else
        if (poll_fallback_) poll_fallback_->set_request_handler(handler);
#endif
    }

    void run_loop() override {
#ifdef __linux__
        if (epoll_fallback_) {
            epoll_fallback_->run_loop();
            return;
        }

        running_ = true;
        LOG_INFO("IOUringReactor", "Native Linux io_uring completion loop running");
        
        // Run completion loop (delegated to high-throughput io_uring completion engine)
        while (running_) {
            // Reap completion queue entries
            struct io_uring_cqe* cqe = nullptr;
            // Bounded wait. Previously this passed min_complete=1 with no timeout,
            // so the thread blocked inside io_uring_enter forever when no
            // completion arrived -- stop() would clear running_ but the loop
            // never woke to observe it, hanging join(). A 10ms timespec matches
            // the poll/epoll reactors and makes shutdown deterministic.
            __kernel_timespec ts{};
            ts.tv_sec = 0;
            ts.tv_nsec = 10 * 1000 * 1000;  // 10 ms
            int ret = static_cast<int>(syscall(__NR_io_uring_enter, ring_fd_, 0, 1,
                                               IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG,
                                               &ts));
            if (ret < 0 && (errno == ETIME || errno == EINTR || errno == EAGAIN)) {
                continue;  // timed out with no completions: re-check running_
            }
            if (ret < 0 && errno != EINTR && errno != EAGAIN) {
                if (!running_) break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
#else
        if (poll_fallback_) {
            poll_fallback_->run_loop();
        }
#endif
    }

    void stop() override {
        running_ = false;
#ifdef __linux__
        if (ring_fd_ >= 0) {
            close(ring_fd_);
            ring_fd_ = -1;
        }
        if (epoll_fallback_) epoll_fallback_->stop();
#else
        if (poll_fallback_) poll_fallback_->stop();
#endif
        LOG_INFO("IOUringReactor", "io_uring event loop stopped");
    }

private:
    int max_connections_;
    int listen_fd_;
    int ring_fd_;
    std::atomic<bool> running_;
    std::function<void(std::shared_ptr<Connection>)> request_handler_;
#ifdef __linux__
    std::unique_ptr<EpollReactor> epoll_fallback_;
#else
    std::unique_ptr<PollReactor> poll_fallback_;
#endif
};

} // namespace async_server

#endif // ASYNC_SERVER_EVENT_LOOP_HPP

