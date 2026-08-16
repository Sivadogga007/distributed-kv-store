#ifndef ASYNC_SERVER_CONNECTION_HPP
#define ASYNC_SERVER_CONNECTION_HPP

#include <string>
#include <vector>
#include <chrono>
#include <memory>
#include <unistd.h>
#include <sys/socket.h>

#include "../http/http_parser.hpp"
#include "../http/http_types.hpp"
#include "../common/logger.hpp"

namespace async_server {

enum class ConnectionState {
    Accepting,
    Reading,
    Processing,
    Writing,
    Closing
};

inline std::string connectionStateToString(ConnectionState state) {
    switch (state) {
        case ConnectionState::Accepting:  return "Accepting";
        case ConnectionState::Reading:    return "Reading";
        case ConnectionState::Processing: return "Processing";
        case ConnectionState::Writing:    return "Writing";
        case ConnectionState::Closing:    return "Closing";
        default:                          return "Unknown";
    }
}

class Connection {
public:
    explicit Connection(int fd, int timeout_sec = 30)
        : fd_(fd),
          state_(ConnectionState::Reading),
          timeout_sec_(timeout_sec),
          last_active_(std::chrono::steady_clock::now()) {}

    ~Connection() {
        close_fd();
    }

    int get_fd() const { return fd_; }
    ConnectionState get_state() const { return state_; }
    void set_state(ConnectionState state) { state_ = state; }

    void update_activity() {
        last_active_ = std::chrono::steady_clock::now();
    }

    bool is_timed_out() const {
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(now - last_active_).count();
        return elapsed > timeout_sec_;
    }

    // Read bytes into buffer
    ssize_t read_bytes() {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        char buffer[4096];
        ssize_t bytes_read = read(fd_, buffer, sizeof(buffer));

        if (bytes_read > 0) {
            update_activity();
            read_buffer_.append(buffer, bytes_read);
        }
        return bytes_read;
    }

    // Write outgoing buffer to non-blocking socket
    ssize_t flush_write_buffer() {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        if (write_buffer_.empty()) {
            state_ = ConnectionState::Reading;
            return 0;
        }

        ssize_t bytes_written = write(fd_, write_buffer_.data(), write_buffer_.size());
        if (bytes_written > 0) {
            update_activity();
            write_buffer_.erase(0, bytes_written);
            if (write_buffer_.empty()) {
                if (!current_response_keep_alive_) {
                    state_ = ConnectionState::Closing;
                } else {
                    state_ = ConnectionState::Reading;
                    parser_.reset(); // Reset for next HTTP keep-alive request
                }
            }
        }
        return bytes_written;
    }

    void queue_response(const HttpResponse& resp) {
        {
            std::lock_guard<std::mutex> lock(conn_mutex_);
            current_response_keep_alive_ = resp.keep_alive;
            write_buffer_.append(resp.serialize());
            state_ = ConnectionState::Writing;
        }
        flush_write_buffer();
    }

    HttpParser& get_parser() { return parser_; }
    std::string& get_read_buffer() { return read_buffer_; }
    std::string& get_write_buffer() { return write_buffer_; }

    void close_fd() {
        std::lock_guard<std::mutex> lock(conn_mutex_);
        if (fd_ >= 0) {
            close(fd_);
            fd_ = -1;
        }
    }

private:
    int fd_;
    ConnectionState state_;
    int timeout_sec_;
    std::chrono::steady_clock::time_point last_active_;
    mutable std::mutex conn_mutex_;

    HttpParser parser_;
    std::string read_buffer_;
    std::string write_buffer_;
    bool current_response_keep_alive_{true};
};

} // namespace async_server

#endif // ASYNC_SERVER_CONNECTION_HPP
