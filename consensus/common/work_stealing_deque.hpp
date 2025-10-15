#ifndef SCHEDULER_WORK_STEALING_DEQUE_HPP
#define SCHEDULER_WORK_STEALING_DEQUE_HPP

#include <deque>
#include <mutex>
#include <optional>
#include "task.hpp"

namespace scheduler {

class WorkStealingDeque {
public:
    WorkStealingDeque() = default;
    ~WorkStealingDeque() = default;

    // Disallow copy
    WorkStealingDeque(const WorkStealingDeque&) = delete;
    WorkStealingDeque& operator=(const WorkStealingDeque&) = delete;

    // Push task onto local end (LIFO - tail)
    void push(Task task) {
        std::lock_guard<std::mutex> lock(mutex_);
        deque_.push_back(std::move(task));
    }

    // Pop task from local end (LIFO - tail)
    std::optional<Task> pop() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (deque_.empty()) {
            return std::nullopt;
        }
        Task task = std::move(deque_.back());
        deque_.pop_back();
        return task;
    }

    // Steal task from foreign end (FIFO - head) by idle threads
    std::optional<Task> steal() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (deque_.empty()) {
            return std::nullopt;
        }
        Task task = std::move(deque_.front());
        deque_.pop_front();
        return task;
    }

    bool empty() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return deque_.empty();
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return deque_.size();
    }

private:
    mutable std::mutex mutex_;
    std::deque<Task> deque_;
};

} // namespace scheduler

#endif // SCHEDULER_WORK_STEALING_DEQUE_HPP
