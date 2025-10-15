#ifndef SCHEDULER_WORKER_REGISTRY_HPP
#define SCHEDULER_WORKER_REGISTRY_HPP

#include <string>
#include <unordered_map>
#include <vector>
#include <mutex>
#include <chrono>
#include <algorithm>
#include "../common/task.hpp"
#include "../common/logger.hpp"

namespace scheduler {

struct WorkerMetadata {
    std::string worker_id;
    std::string host;
    int port{0};
    int capacity{10};
    int current_load{0};
    int64_t last_heartbeat_ms{0};
    WorkerStatus status{WorkerStatus::Healthy};
    std::vector<std::string> assigned_task_ids;
};

class WorkerRegistry {
public:
    WorkerRegistry() = default;

    bool register_worker(const std::string& worker_id, const std::string& host, int port, int capacity) {
        std::lock_guard<std::mutex> lock(mutex_);
        int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

        auto& worker = registry_[worker_id];
        worker.worker_id = worker_id;
        worker.host = host;
        worker.port = port;
        worker.capacity = capacity;
        worker.current_load = 0;
        worker.last_heartbeat_ms = now_ms;
        worker.status = WorkerStatus::Healthy;

        LOG_INFO("WorkerRegistry", "Registered worker " + worker_id + " (" + host + ":" + std::to_string(port) + "), capacity=" + std::to_string(capacity));
        return true;
    }

    bool update_heartbeat(const std::string& worker_id, int current_load) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = registry_.find(worker_id);
        if (it == registry_.end()) {
            return false;
        }
        int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

        it->second.last_heartbeat_ms = now_ms;
        it->second.current_load = current_load;
        if (it->second.status == WorkerStatus::Suspected) {
            it->second.status = WorkerStatus::Healthy;
            LOG_INFO("WorkerRegistry", "Worker " + worker_id + " recovered to Healthy state");
        }
        return true;
    }

    void assign_task(const std::string& worker_id, const std::string& task_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = registry_.find(worker_id);
        if (it != registry_.end()) {
            it->second.assigned_task_ids.push_back(task_id);
            it->second.current_load++;
        }
    }

    void remove_assigned_task(const std::string& worker_id, const std::string& task_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = registry_.find(worker_id);
        if (it != registry_.end()) {
            auto& vec = it->second.assigned_task_ids;
            vec.erase(std::remove(vec.begin(), vec.end(), task_id), vec.end());
            if (it->second.current_load > 0) {
                it->second.current_load--;
            }
        }
    }

    std::string select_least_loaded_worker() {
        std::lock_guard<std::mutex> lock(mutex_);
        std::string best_worker_id;
        int min_load = INT32_MAX;

        for (const auto& [id, worker] : registry_) {
            if (worker.status == WorkerStatus::Healthy && worker.current_load < worker.capacity) {
                if (worker.current_load < min_load) {
                    min_load = worker.current_load;
                    best_worker_id = id;
                }
            }
        }
        return best_worker_id;
    }

    std::vector<WorkerMetadata> get_all_workers() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<WorkerMetadata> workers;
        for (const auto& kv : registry_) {
            workers.push_back(kv.second);
        }
        return workers;
    }

    std::optional<WorkerMetadata> get_worker(const std::string& worker_id) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = registry_.find(worker_id);
        if (it != registry_.end()) {
            return it->second;
        }
        return std::nullopt;
    }

    void update_worker_status(const std::string& worker_id, WorkerStatus new_status) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = registry_.find(worker_id);
        if (it != registry_.end()) {
            it->second.status = new_status;
        }
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return registry_.size();
    }

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, WorkerMetadata> registry_;
};

} // namespace scheduler

#endif // SCHEDULER_WORKER_REGISTRY_HPP
