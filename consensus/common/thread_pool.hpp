#ifndef SCHEDULER_THREAD_POOL_HPP
#define SCHEDULER_THREAD_POOL_HPP

#include <vector>
#include <thread>
#include <atomic>
#include <random>
#include <chrono>
#include <memory>
#include <unordered_map>
#include <future>

#include "task.hpp"
#include "work_stealing_deque.hpp"
#include "priority_queue.hpp"
#include "logger.hpp"

namespace scheduler {

class ThreadPool {
public:
    explicit ThreadPool(size_t num_threads = std::thread::hardware_concurrency())
        : num_threads_(num_threads > 0 ? num_threads : 1), running_(false) {
        for (size_t i = 0; i < num_threads_; ++i) {
            local_deques_.push_back(std::make_unique<WorkStealingDeque>());
        }
    }

    ~ThreadPool() {
        shutdown();
    }

    void start() {
        if (running_) return;
        running_ = true;

        for (size_t i = 0; i < num_threads_; ++i) {
            workers_.emplace_back(&ThreadPool::worker_loop, this, i);
        }
        LOG_INFO("ThreadPool", "Started thread pool with " + std::to_string(num_threads_) + " worker threads");
    }

    void submit(Task task) {
        if (!running_) return;

        // Assign execution wrapper if callable is present
        size_t thread_id = rand_dist_(rng_) % num_threads_;
        local_deques_[thread_id]->push(std::move(task));
        total_tasks_submitted_++;
    }

    void submit_global(Task task) {
        if (!running_) return;
        global_queue_.push(std::move(task));
        total_tasks_submitted_++;
    }

    void shutdown(int timeout_ms = 5000) {
        if (!running_) return;
        LOG_INFO("ThreadPool", "Initiating graceful shutdown of thread pool...");

        running_ = false;
        global_queue_.shutdown();

        // Wait for workers to join
        auto start_time = std::chrono::steady_clock::now();
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers_.clear();
        LOG_INFO("ThreadPool", "ThreadPool shutdown complete. Total tasks submitted: " +
                 std::to_string(total_tasks_submitted_.load()) + ", completed: " +
                 std::to_string(total_tasks_completed_.load()) + ", failed: " +
                 std::to_string(total_tasks_failed_.load()));
    }

    size_t get_num_threads() const { return num_threads_; }
    uint64_t get_submitted_count() const { return total_tasks_submitted_.load(); }
    uint64_t get_completed_count() const { return total_tasks_completed_.load(); }
    uint64_t get_failed_count() const { return total_tasks_failed_.load(); }

    void set_on_task_complete_callback(std::function<void(const TaskResult&)> callback) {
        on_task_complete_ = callback;
    }

private:
    void worker_loop(size_t index) {
        while (running_ || !global_queue_.empty() || has_local_work(index)) {
            std::optional<Task> opt_task = std::nullopt;

            // 1. Try local LIFO deque
            opt_task = local_deques_[index]->pop();

            // 2. Try stealing FIFO from other worker deques
            if (!opt_task) {
                size_t start_idx = (index + 1) % num_threads_;
                for (size_t i = 0; i < num_threads_ - 1; ++i) {
                    size_t victim = (start_idx + i) % num_threads_;
                    opt_task = local_deques_[victim]->steal();
                    if (opt_task) {
                        break;
                    }
                }
            }

            // 3. Try global priority queue
            if (!opt_task) {
                opt_task = global_queue_.pop();
            }

            // Execute if task found
            if (opt_task) {
                execute_task(index, std::move(*opt_task));
            } else {
                // Yield / sleep briefly to reduce CPU spinning
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
    }

    bool has_local_work(size_t index) {
        if (!local_deques_[index]->empty()) return true;
        for (size_t i = 0; i < num_threads_; ++i) {
            if (!local_deques_[i]->empty()) return true;
        }
        return false;
    }

    void execute_task(size_t thread_index, Task task) {
        auto start = std::chrono::steady_clock::now();
        task.status = TaskStatus::Running;
        TaskResult result;
        result.task_id = task.id;
        result.worker_id = "thread-" + std::to_string(thread_index);
        result.trace_id = task.trace_id;

        try {
            if (task.executable) {
                task.executable();
            }
            task.status = TaskStatus::Completed;
            result.status = TaskStatus::Completed;
            total_tasks_completed_++;
        } catch (const std::exception& e) {
            task.status = TaskStatus::Failed;
            task.error_message = e.what();
            result.status = TaskStatus::Failed;
            result.error_message = e.what();
            total_tasks_failed_++;
            LOG_TRACE_ERROR("ThreadPool", task.trace_id, "Task execution failed: " + std::string(e.what()));
        } catch (...) {
            task.status = TaskStatus::Failed;
            task.error_message = "Unknown exception occurred during execution";
            result.status = TaskStatus::Failed;
            result.error_message = task.error_message;
            total_tasks_failed_++;
            LOG_TRACE_ERROR("ThreadPool", task.trace_id, "Task execution failed with unknown error");
        }

        auto end = std::chrono::steady_clock::now();
        result.execution_time_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();

        if (on_task_complete_) {
            on_task_complete_(result);
        }
    }

    size_t num_threads_;
    std::atomic<bool> running_;
    std::vector<std::thread> workers_;
    std::vector<std::unique_ptr<WorkStealingDeque>> local_deques_;
    ThreadSafePriorityQueue global_queue_;

    std::atomic<uint64_t> total_tasks_submitted_{0};
    std::atomic<uint64_t> total_tasks_completed_{0};
    std::atomic<uint64_t> total_tasks_failed_{0};

    std::function<void(const TaskResult&)> on_task_complete_;

    thread_local static std::mt19937 rng_;
    std::uniform_int_distribution<size_t> rand_dist_{0, 1000000};
};

inline thread_local std::mt19937 ThreadPool::rng_{std::random_device{}()};

} // namespace scheduler

#endif // SCHEDULER_THREAD_POOL_HPP
