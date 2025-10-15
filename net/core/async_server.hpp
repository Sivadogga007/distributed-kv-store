#ifndef ASYNC_SERVER_ASYNC_SERVER_HPP
#define ASYNC_SERVER_ASYNC_SERVER_HPP

#include <string>
#include <memory>
#include <thread>
#include <vector>
#include <atomic>
#include <queue>
#include <mutex>
#include <condition_variable>

#include "event_loop.hpp"
#include "connection.hpp"
#include "../http/http_router.hpp"
#include "../common/socket_utils.hpp"
#include "../common/logger.hpp"
#include "../common/metrics.hpp"

namespace async_server {

class WorkerThreadPool {
public:
    explicit WorkerThreadPool(size_t num_threads) : running_(false) {
        for (size_t i = 0; i < num_threads; ++i) {
            workers_.emplace_back(&WorkerThreadPool::worker_loop, this);
        }
        running_ = true;
    }

    ~WorkerThreadPool() {
        shutdown();
    }

    void submit(std::function<void()> task) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            tasks_.push(task);
        }
        cv_.notify_one();
    }

    void shutdown() {
        if (!running_) return;
        running_ = false;
        cv_.notify_all();
        for (auto& w : workers_) {
            if (w.joinable()) w.join();
        }
        workers_.clear();
    }

private:
    void worker_loop() {
        while (running_) {
            std::function<void()> task;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                cv_.wait(lock, [this] { return !tasks_.empty() || !running_; });
                if (!running_ && tasks_.empty()) break;
                task = tasks_.front();
                tasks_.pop();
            }
            if (task) task();
        }
    }

    std::atomic<bool> running_;
    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> tasks_;
    std::mutex mutex_;
    std::condition_variable cv_;
};

class AsyncServer {
public:
    AsyncServer(int port, HttpRouter router, int num_worker_threads = 4, int max_connections = 10000, EventLoopType type = EventLoopType::EpollReactor)
        : port_(port),
          router_(router),
          max_connections_(max_connections),
          listen_fd_(-1),
          running_(false),
          worker_pool_(num_worker_threads) {
        if (type == EventLoopType::PollReactor) {
            reactor_ = std::make_unique<PollReactor>(max_connections);
        } else if (type == EventLoopType::IOUringCompletion) {
            reactor_ = std::make_unique<IOUringReactor>(max_connections);
        } else {
            reactor_ = std::make_unique<EpollReactor>(max_connections);
        }
    }

    ~AsyncServer() {
        stop();
    }

    bool start() {
        listen_fd_ = SocketUtils::create_listen_socket(port_, true);
        if (listen_fd_ < 0) return false;

        reactor_->init(listen_fd_);
        reactor_->set_request_handler([this](std::shared_ptr<Connection> conn) {
            handle_request(conn);
        });

        running_ = true;
        reactor_thread_ = std::thread([this]() {
            reactor_->run_loop();
        });

        LOG_INFO("AsyncServer", "Async Request Server started on port " + std::to_string(port_));
        return true;
    }

    void stop() {
        if (!running_) return;
        running_ = false;

        if (reactor_) reactor_->stop();
        if (reactor_thread_.joinable()) reactor_thread_.join();

        worker_pool_.shutdown();

        if (listen_fd_ >= 0) {
            close(listen_fd_);
            listen_fd_ = -1;
        }
        LOG_INFO("AsyncServer", "Async Request Server stopped");
    }

private:
    void handle_request(std::shared_ptr<Connection> conn) {
        auto req = conn->get_parser().get_request();

        // Dispatch CPU/DB work to worker thread pool so reactor event loop stays unblocked
        worker_pool_.submit([this, conn, req]() {
            auto start = std::chrono::steady_clock::now();

            HttpResponse resp = router_.dispatch(req);
            resp.keep_alive = req.keep_alive;

            // Queue response back to connection buffer
            conn->queue_response(resp);

            auto end = std::chrono::steady_clock::now();
            int64_t latency_us = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
            ServerMetrics::getInstance().record_request_processed(latency_us);
        });
    }

    int port_;
    HttpRouter router_;
    int max_connections_;
    int listen_fd_;
    std::atomic<bool> running_;

    WorkerThreadPool worker_pool_;
    std::unique_ptr<IEventLoop> reactor_;
    std::thread reactor_thread_;
};

} // namespace async_server

#endif // ASYNC_SERVER_ASYNC_SERVER_HPP
