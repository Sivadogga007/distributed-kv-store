#ifndef DISTRIBUTED_KV_SELECT_POLL_REACTOR_HPP
#define DISTRIBUTED_KV_SELECT_POLL_REACTOR_HPP

#include <vector>
#include <functional>
#include <iostream>
#include <poll.h>
#include <sys/select.h>
#include <unistd.h>

namespace net {

enum class EventType {
    READ = 1,
    WRITE = 2
};

struct ReactorEvent {
    int fd;
    EventType type;
    std::function<void(int)> handler;
};

// Baseline POSIX Poll Reactor (O(N) descriptor scan)
class PollReactor {
public:
    PollReactor() = default;

    void register_fd(int fd, EventType type, std::function<void(int)> handler) {
        handlers_[fd] = handler;
        struct pollfd pfd{};
        pfd.fd = fd;
        pfd.events = (type == EventType::READ) ? POLLIN : POLLOUT;
        pfd.revents = 0;
        poll_fds_.push_back(pfd);
    }

    int poll_once(int timeout_ms = 10) {
        if (poll_fds_.empty()) return 0;
        int n_ready = poll(poll_fds_.data(), poll_fds_.size(), timeout_ms);
        if (n_ready <= 0) return n_ready;

        for (auto& pfd : poll_fds_) {
            if (pfd.revents & (POLLIN | POLLOUT)) {
                if (handlers_.count(pfd.fd)) {
                    handlers_[pfd.fd](pfd.fd);
                }
            }
        }
        return n_ready;
    }

    size_t size() const { return poll_fds_.size(); }

private:
    std::vector<struct pollfd> poll_fds_;
    std::unordered_map<int, std::function<void(int)>> handlers_;
};

} // namespace net

#endif // DISTRIBUTED_KV_SELECT_POLL_REACTOR_HPP
