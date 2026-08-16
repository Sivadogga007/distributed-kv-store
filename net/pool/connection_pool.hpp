#ifndef ASYNC_SERVER_CONNECTION_POOL_HPP
#define ASYNC_SERVER_CONNECTION_POOL_HPP

#include <string>
#include <vector>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <chrono>
#include <memory>
#include <atomic>
#include <functional>

#include "../common/logger.hpp"

namespace async_server {

enum class PoolExhaustionPolicy {
    FailFast,
    QueueWithBackpressure,
    BlockWithTimeout
};

struct DbConnection {
    int id;
    std::string db_name;
    bool is_healthy{true};
    int64_t last_used_ms{0};
    int total_queries_executed{0};

    bool ping() const {
        return is_healthy;
    }
};

class ConnectionPool {
public:
    ConnectionPool(int max_pool_size,
                   PoolExhaustionPolicy policy = PoolExhaustionPolicy::QueueWithBackpressure,
                   int checkout_timeout_ms = 1000)
        : max_pool_size_(max_pool_size),
          exhaustion_policy_(policy),
          checkout_timeout_ms_(checkout_timeout_ms),
          total_connections_created_(0) {

        for (int i = 0; i < max_pool_size / 2; ++i) {
            auto conn = create_new_connection();
            if (conn) available_pool_.push(conn);
        }
        LOG_INFO("ConnectionPool", "Initialized connection pool with capacity=" + std::to_string(max_pool_size));
    }

    ~ConnectionPool() {
        shutdown();
    }

    std::shared_ptr<DbConnection> checkout() {
        std::unique_lock<std::mutex> lock(mutex_);

        // 1. Check if an existing healthy connection is available
        while (!available_pool_.empty()) {
            auto conn = available_pool_.front();
            available_pool_.pop();

            if (conn->ping()) {
                active_checkouts_++;
                int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count();
                conn->last_used_ms = now_ms;
                return conn;
            } else {
                LOG_WARN("ConnectionPool", "Evicting unhealthy connection ID " + std::to_string(conn->id));
                evicted_connections_count_++;
                total_connections_created_--;
            }
        }

        // 2. Try creating a new connection if below capacity limit
        if (total_connections_created_ < max_pool_size_) {
            auto conn = create_new_connection();
            if (conn) {
                active_checkouts_++;
                return conn;
            }
        }

        // 3. Handle Pool Exhaustion
        if (exhaustion_policy_ == PoolExhaustionPolicy::FailFast) {
            LOG_ERROR("ConnectionPool", "Pool Exhaustion: FailFast policy triggered! Active checkouts: " + std::to_string(active_checkouts_.load()));
            return nullptr;
        }

        // Queue with backpressure / timeout
        LOG_WARN("ConnectionPool", "Pool Exhaustion: Waiting on checkout queue (Timeout: " + std::to_string(checkout_timeout_ms_) + "ms)...");
        if (!cv_.wait_for(lock, std::chrono::milliseconds(checkout_timeout_ms_), [this] {
            return !available_pool_.empty();
        })) {
            LOG_ERROR("ConnectionPool", "Checkout timed out under heavy pool pressure!");
            return nullptr;
        }

        if (!available_pool_.empty()) {
            auto conn = available_pool_.front();
            available_pool_.pop();
            active_checkouts_++;
            return conn;
        }

        return nullptr;
    }

    void checkin(std::shared_ptr<DbConnection> conn, bool mark_unhealthy = false) {
        if (!conn) return;

        std::lock_guard<std::mutex> lock(mutex_);
        if (active_checkouts_ > 0) active_checkouts_--;

        if (mark_unhealthy || !conn->ping()) {
            LOG_WARN("ConnectionPool", "Evicting corrupted connection ID " + std::to_string(conn->id) + " on checkin");
            evicted_connections_count_++;
            total_connections_created_--;
            cv_.notify_one();
            return;
        }

        available_pool_.push(conn);
        cv_.notify_one();
    }

    void shutdown() {
        std::lock_guard<std::mutex> lock(mutex_);
        while (!available_pool_.empty()) {
            available_pool_.pop();
        }
        total_connections_created_ = 0;
        active_checkouts_ = 0;
    }

    int get_active_checkouts() const { return active_checkouts_.load(); }
    int get_available_count() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return available_pool_.size();
    }
    int get_evicted_count() const { return evicted_connections_count_.load(); }

private:
    std::shared_ptr<DbConnection> create_new_connection() {
        auto conn = std::make_shared<DbConnection>();
        conn->id = ++total_connections_created_;
        conn->db_name = "postgresql_db";
        conn->is_healthy = true;
        return conn;
    }

    int max_pool_size_;
    PoolExhaustionPolicy exhaustion_policy_;
    int checkout_timeout_ms_;

    mutable std::mutex mutex_;
    std::condition_variable cv_;

    std::queue<std::shared_ptr<DbConnection>> available_pool_;
    std::atomic<int> total_connections_created_{0};
    std::atomic<int> active_checkouts_{0};
    std::atomic<int> evicted_connections_count_{0};
};

} // namespace async_server

#endif // ASYNC_SERVER_CONNECTION_POOL_HPP
