#ifndef SCHEDULER_FAILURE_DETECTOR_HPP
#define SCHEDULER_FAILURE_DETECTOR_HPP

#include <thread>
#include <atomic>
#include <chrono>
#include <functional>

#include "worker_registry.hpp"
#include "../common/logger.hpp"

namespace scheduler {

class FailureDetector {
public:
    FailureDetector(WorkerRegistry& registry,
                    std::function<void(const std::string& dead_worker_id, const std::vector<std::string>& orphan_task_ids)> on_worker_dead_callback,
                    int heartbeat_timeout_ms = 3000)
        : registry_(registry),
          on_worker_dead_callback_(on_worker_dead_callback),
          heartbeat_timeout_ms_(heartbeat_timeout_ms),
          running_(false) {}

    ~FailureDetector() {
        stop();
    }

    void start() {
        if (running_) return;
        running_ = true;
        monitor_thread_ = std::thread(&FailureDetector::monitor_loop, this);
        LOG_INFO("FailureDetector", "Started worker heartbeat failure detector (Timeout: " + std::to_string(heartbeat_timeout_ms_) + "ms)");
    }

    void stop() {
        if (!running_) return;
        running_ = false;
        if (monitor_thread_.joinable()) {
            monitor_thread_.join();
        }
        LOG_INFO("FailureDetector", "Stopped failure detector");
    }

private:
    void monitor_loop() {
        while (running_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();

            auto workers = registry_.get_all_workers();
            for (const auto& worker : workers) {
                int64_t elapsed = now_ms - worker.last_heartbeat_ms;

                if (worker.status == WorkerStatus::Healthy && elapsed > heartbeat_timeout_ms_) {
                    registry_.update_worker_status(worker.worker_id, WorkerStatus::Suspected);
                    LOG_WARN("FailureDetector", "Worker " + worker.worker_id + " missed heartbeats for " + std::to_string(elapsed) + "ms. Status -> Suspected");
                } else if (worker.status == WorkerStatus::Suspected && elapsed > 2 * heartbeat_timeout_ms_) {
                    registry_.update_worker_status(worker.worker_id, WorkerStatus::Dead);
                    LOG_ERROR("FailureDetector", "Worker " + worker.worker_id + " declared DEAD after " + std::to_string(elapsed) + "ms. Re-assigning orphaned tasks...");

                    if (on_worker_dead_callback_) {
                        on_worker_dead_callback_(worker.worker_id, worker.assigned_task_ids);
                    }
                }
            }
        }
    }

    WorkerRegistry& registry_;
    std::function<void(const std::string&, const std::vector<std::string>&)> on_worker_dead_callback_;
    int heartbeat_timeout_ms_;
    std::atomic<bool> running_;
    std::thread monitor_thread_;
};

} // namespace scheduler

#endif // SCHEDULER_FAILURE_DETECTOR_HPP
